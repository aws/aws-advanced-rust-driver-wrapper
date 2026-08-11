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

//! Concrete implementation of [`ClusterTopologyMonitor`] and [`Monitor`].
//!
//! Owns a background connection, periodically queries cluster topology,
//! and writes results to the [`StorageService`]. Managed by [`MonitorService`]
//! for lifecycle (expiration, stuck detection, cleanup).
//!
//! Operates in two modes:
//! - Regular mode: connected to a verified writer, periodically refreshes topology.
//! - Panic mode: writer connection lost, spawns node workers that race to find
//!   a new writer across all cluster instances.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use parking_lot::Mutex;
use rand::Rng;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::DatabaseDialect;
use crate::errors::error_handler::ErrorCategory;
use crate::errors::plugin_error::PluginError;
use crate::events::EventEnvelope;
use crate::host_info::{HostAvailability, HostRole, HostSpec};
use crate::host_list_provider::cluster_topology_monitor::{
    ClusterTopology, ClusterTopologyMonitor,
};
use crate::host_list_provider::topology_utils::TopologyUtils;
use crate::monitoring::monitor::{Monitor, MonitorState};
use crate::properties::Properties;
use crate::rds_utils;

use super::aurora_topology_utils::AuroraTopologyUtils;

// ─── Constants ────────────────────────────────────────────────────────────────

const HIGH_REFRESH_PERIOD_AFTER_PANIC_NS: u64 = 30_000_000_000;
const STABLE_TOPOLOGIES_DURATION_NS: u64 = 15_000_000_000;
const INITIAL_BACKOFF_MS: u64 = 100;
const MAX_BACKOFF_MS: u64 = 10_000;
const NODE_WORKER_POLL_MS: u64 = 100;
const MONITORING_PROPERTY_PREFIX: &str = "topology-monitoring-";
const DEFAULT_MONITORING_CONNECT_TIMEOUT_MS: &str = "5000";

// ─── MonitoringConnection trait ───────────────────────────────────────────────

/// Type-erased monitoring connection.
///
/// Implemented by a generic struct that knows the concrete driver type internally.
/// The monitor interacts with connections only through this trait.
#[async_trait]
pub trait MonitoringConnection: Send {
    async fn query_for_topology(
        &mut self,
        topology_utils: &dyn TopologyUtils,
        initial_host_spec: &HostSpec,
        instance_template: &HostSpec,
    ) -> Result<Option<Vec<HostSpec>>, PluginError>;

    async fn is_writer_instance(
        &mut self,
        topology_utils: &dyn TopologyUtils,
    ) -> Result<bool, PluginError>;

    async fn host_role(&mut self, dialect: DatabaseDialect) -> Result<HostRole, PluginError>;

    async fn host_id(
        &mut self,
        dialect: DatabaseDialect,
    ) -> Result<Option<(String, String)>, PluginError>;
}

// ─── MonitoringConnectFn ──────────────────────────────────────────────────────

/// Type-erased async connection factory.
///
/// Created by `RdsHostListProvider` when concrete driver types are known.
/// Called by the monitor to open connections to cluster nodes without knowing
/// the driver specifics.
pub type MonitoringConnectFn = Arc<
    dyn Fn(
            HostSpec,
            Properties,
        ) -> Pin<
            Box<dyn Future<Output = Result<Box<dyn MonitoringConnection>, PluginError>> + Send>,
        > + Send
        + Sync,
>;

// ─── MonitorSharedState ───────────────────────────────────────────────────────

/// Mutable coordination state shared between the main monitor loop and node workers.
#[allow(clippy::type_complexity)]
struct MonitorSharedState {
    writer_host_spec: Mutex<Option<HostSpec>>,
    last_known_writer: Mutex<Option<HostSpec>>,
    node_threads_writer: Mutex<Option<HostSpec>>,
    node_threads_latest_topology: Mutex<Option<Vec<HostSpec>>>,
    node_threads_stop: AtomicBool,
    reader_topologies_by_id: Mutex<HashMap<String, Vec<HostSpec>>>,
    completed_one_cycle: Mutex<HashSet<String>>,
    stable_topologies_start_ns: AtomicU64,
    high_refresh_rate_end_ns: AtomicU64,
    drop_monitoring_connection: AtomicBool,
    node_threads_connections: Mutex<HashMap<String, (HostSpec, Box<dyn MonitoringConnection>)>>,
    reset_requested: AtomicBool,
    fatal_error: Mutex<Option<String>>,
}

impl MonitorSharedState {
    fn new() -> Self {
        Self {
            writer_host_spec: Mutex::new(None),
            last_known_writer: Mutex::new(None),
            node_threads_writer: Mutex::new(None),
            node_threads_latest_topology: Mutex::new(None),
            node_threads_stop: AtomicBool::new(false),
            reader_topologies_by_id: Mutex::new(HashMap::new()),
            completed_one_cycle: Mutex::new(HashSet::new()),
            stable_topologies_start_ns: AtomicU64::new(0),
            high_refresh_rate_end_ns: AtomicU64::new(0),
            drop_monitoring_connection: AtomicBool::new(false),
            node_threads_connections: Mutex::new(HashMap::new()),
            reset_requested: AtomicBool::new(false),
            fatal_error: Mutex::new(None),
        }
    }

    fn record_fatal_error(&self, message: String) {
        let mut guard = self.fatal_error.lock();
        if guard.is_none() {
            log::error!("[ClusterTopologyMonitor] {}", message);
            *guard = Some(message);
        }
        self.node_threads_stop.store(true, Ordering::SeqCst);
    }

    fn reset(&self) {
        *self.writer_host_spec.lock() = None;
        *self.last_known_writer.lock() = None;
        *self.node_threads_writer.lock() = None;
        *self.node_threads_latest_topology.lock() = None;
        self.node_threads_stop.store(true, Ordering::SeqCst);
        self.reader_topologies_by_id.lock().clear();
        self.completed_one_cycle.lock().clear();
        self.stable_topologies_start_ns.store(0, Ordering::SeqCst);
        self.high_refresh_rate_end_ns.store(0, Ordering::SeqCst);
        self.drop_monitoring_connection
            .store(true, Ordering::SeqCst);
        self.node_threads_connections.lock().clear();
        self.reset_requested.store(true, Ordering::SeqCst);
    }
}

// ─── ClusterTopologyMonitorImpl ───────────────────────────────────────────────

pub struct ClusterTopologyMonitorConfig {
    pub core_services: &'static CoreServicesContainer,
    pub cluster_id: String,
    pub initial_host_spec: HostSpec,
    pub instance_template: HostSpec,
    pub props: Properties,
    pub refresh_rate_ns: u64,
    pub high_refresh_rate_ns: u64,
    pub dialect: DatabaseDialect,
    pub connect_fn: MonitoringConnectFn,
}

pub struct ClusterTopologyMonitorImpl {
    core_services: &'static CoreServicesContainer,
    cluster_id: String,
    initial_host_spec: HostSpec,
    instance_template: HostSpec,
    props: Properties,
    monitoring_props: Properties,
    refresh_rate_ns: u64,
    high_refresh_rate_ns: u64,
    dialect: DatabaseDialect,
    connect_fn: MonitoringConnectFn,

    stopped: Arc<AtomicBool>,
    last_activity: Arc<Mutex<Instant>>,

    request_to_update: Arc<AtomicBool>,
    wake_notify: Arc<Notify>,
    topology_updated_notify: Arc<Notify>,
    topology_generation: Arc<AtomicU64>,

    task_handle: Mutex<Option<JoinHandle<()>>>,

    shared: Arc<MonitorSharedState>,
}

impl ClusterTopologyMonitorImpl {
    pub fn new(config: ClusterTopologyMonitorConfig) -> Self {
        let monitoring_props = build_monitoring_properties(&config.props);

        Self {
            core_services: config.core_services,
            cluster_id: config.cluster_id,
            initial_host_spec: config.initial_host_spec,
            instance_template: config.instance_template,
            props: config.props,
            monitoring_props,
            refresh_rate_ns: config.refresh_rate_ns,
            high_refresh_rate_ns: config.high_refresh_rate_ns,
            dialect: config.dialect,
            connect_fn: config.connect_fn,
            stopped: Arc::new(AtomicBool::new(false)),
            last_activity: Arc::new(Mutex::new(Instant::now())),
            request_to_update: Arc::new(AtomicBool::new(false)),
            wake_notify: Arc::new(Notify::new()),
            topology_updated_notify: Arc::new(Notify::new()),
            topology_generation: Arc::new(AtomicU64::new(0)),
            task_handle: Mutex::new(None),
            shared: Arc::new(MonitorSharedState::new()),
        }
    }

    // ─── Topology cache operations ──────────────────────────────────────────

    fn get_stored_hosts(&self) -> Option<Vec<HostSpec>> {
        self.core_services
            .storage_service
            .get_cluster_topology(&self.cluster_id, false)
            .map(|t| t.hosts)
    }

    #[allow(dead_code)]
    fn update_topology_cache(&self, hosts: &[HostSpec]) {
        let ttl = Duration::from_nanos(self.refresh_rate_ns);
        self.core_services.storage_service.set_cluster_topology(
            self.cluster_id.clone(),
            ClusterTopology {
                hosts: hosts.to_vec(),
            },
            ttl,
        );
        self.topology_generation.fetch_add(1, Ordering::SeqCst);
        self.request_to_update.store(false, Ordering::SeqCst);
        self.topology_updated_notify.notify_waiters();
    }

    fn clear_topology_cache(&self) {
        self.core_services
            .storage_service
            .remove_cluster_topology(&self.cluster_id);
        self.topology_generation.fetch_add(1, Ordering::SeqCst);
        self.request_to_update.store(false, Ordering::SeqCst);
        self.topology_updated_notify.notify_waiters();
    }

    fn reset(&self) {
        self.shared.reset();
        self.clear_topology_cache();
        self.request_to_update.store(true, Ordering::SeqCst);
        self.wake_notify.notify_waiters();
    }
}

// ─── Monitor trait impl ───────────────────────────────────────────────────────

impl Monitor for ClusterTopologyMonitorImpl {
    fn start(&self) {
        if self.stopped.load(Ordering::SeqCst) {
            return;
        }

        let ctx = MonitorLoopContext {
            core_services: self.core_services,
            cluster_id: self.cluster_id.clone(),
            initial_host_spec: self.initial_host_spec.clone(),
            instance_template: self.instance_template.clone(),
            props: self.monitoring_props.clone(),
            refresh_rate_ns: self.refresh_rate_ns,
            high_refresh_rate_ns: self.high_refresh_rate_ns,
            dialect: self.dialect,
            connect_fn: self.connect_fn.clone(),
            stopped: Arc::clone(&self.stopped),
            last_activity: Arc::clone(&self.last_activity),
            request_to_update: Arc::clone(&self.request_to_update),
            wake_notify: Arc::clone(&self.wake_notify),
            topology_updated_notify: Arc::clone(&self.topology_updated_notify),
            topology_generation: Arc::clone(&self.topology_generation),
            shared: Arc::clone(&self.shared),
        };

        let handle = tokio::spawn(monitor_loop(ctx));
        *self.task_handle.lock() = Some(handle);
    }

    fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.shared.node_threads_stop.store(true, Ordering::SeqCst);
        self.wake_notify.notify_waiters();
    }

    fn close(&self) {
        self.stop();

        if let Some(handle) = self.task_handle.lock().take() {
            handle.abort();
        }

        self.shared.node_threads_connections.lock().clear();
    }

    fn last_activity(&self) -> Instant {
        *self.last_activity.lock()
    }

    fn state(&self) -> MonitorState {
        if self.stopped.load(Ordering::SeqCst) {
            MonitorState::Stopped
        } else {
            MonitorState::Running
        }
    }

    fn can_dispose(&self) -> bool {
        true
    }

    fn process_event(&self, event: &EventEnvelope) {
        if let EventEnvelope::MonitorReset(reset_event) = event {
            log::debug!(
                "[ClusterTopologyMonitor] received reset event for cluster '{}'",
                self.cluster_id
            );
            if reset_event.cluster_id() == self.cluster_id {
                self.reset();
            }
        }
    }

    fn as_any_arc(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }
}

// ─── ClusterTopologyMonitor trait impl ────────────────────────────────────────

#[async_trait]
impl ClusterTopologyMonitor for ClusterTopologyMonitorImpl {
    async fn force_refresh(
        &self,
        verify_writer: bool,
        timeout_ms: u64,
    ) -> Result<Option<Vec<HostSpec>>, PluginError> {
        if let Some(ref msg) = *self.shared.fatal_error.lock() {
            return Err(PluginError::configuration(msg.clone()));
        }

        // Capture generation BEFORE setting any flags. Any topology update that
        // completes after this point will produce a different generation value,
        // which is what the wait loop checks for.
        let gen_before = self.topology_generation.load(Ordering::SeqCst);

        if verify_writer {
            // Enter panic mode, which will verify the topology by re-probing all
            // cluster instances for the writer.
            *self.shared.writer_host_spec.lock() = None;
            self.shared
                .drop_monitoring_connection
                .store(true, Ordering::SeqCst);
        }

        self.request_to_update.store(true, Ordering::SeqCst);
        self.wake_notify.notify_waiters();

        if timeout_ms == 0 {
            return Ok(self.get_stored_hosts());
        }

        let deadline = Duration::from_millis(timeout_ms);
        let start = Instant::now();

        loop {
            let remaining = deadline.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                return Err(PluginError::timeout(format!(
                    "topology not updated within {}ms",
                    timeout_ms
                )));
            }

            if let Some(ref msg) = *self.shared.fatal_error.lock() {
                return Err(PluginError::configuration(msg.clone()));
            }

            tokio::select! {
                _ = self.topology_updated_notify.notified() => {
                    if self.topology_generation.load(Ordering::SeqCst) != gen_before {
                        return Ok(self.get_stored_hosts());
                    }
                }
                _ = tokio::time::sleep(remaining) => {
                    return Err(PluginError::timeout(format!(
                        "topology not updated within {}ms",
                        timeout_ms
                    )));
                }
            }
        }
    }
}

// ─── Monitor loop context ─────────────────────────────────────────────────────

struct MonitorLoopContext {
    core_services: &'static CoreServicesContainer,
    cluster_id: String,
    initial_host_spec: HostSpec,
    instance_template: HostSpec,
    props: Properties,
    refresh_rate_ns: u64,
    high_refresh_rate_ns: u64,
    dialect: DatabaseDialect,
    connect_fn: MonitoringConnectFn,
    stopped: Arc<AtomicBool>,
    last_activity: Arc<Mutex<Instant>>,
    request_to_update: Arc<AtomicBool>,
    wake_notify: Arc<Notify>,
    topology_updated_notify: Arc<Notify>,
    topology_generation: Arc<AtomicU64>,
    shared: Arc<MonitorSharedState>,
}

// ─── Topology refresh context ─────────────────────────────────────────────────

struct TopologyRefreshContext<'a> {
    topology_utils: &'a AuroraTopologyUtils,
    initial_host_spec: &'a HostSpec,
    instance_template: &'a HostSpec,
    core_services: &'a CoreServicesContainer,
    cluster_id: &'a str,
    refresh_rate_ns: u64,
    dialect: DatabaseDialect,
    request_to_update: &'a AtomicBool,
    topology_updated_notify: &'a Notify,
    topology_generation: &'a AtomicU64,
}

// ─── Monitor loop ─────────────────────────────────────────────────────────────

async fn monitor_loop(ctx: MonitorLoopContext) {
    let topology_info = ctx.dialect.topology_info();
    let topology_utils: Option<AuroraTopologyUtils> = topology_info.map(AuroraTopologyUtils::new);

    if topology_utils.is_none() {
        log::error!(
            "[ClusterTopologyMonitor] no topology info available for cluster '{}'; \
             monitor cannot operate without topology queries, stopping",
            ctx.cluster_id
        );
        return;
    }
    let topology_utils = topology_utils.unwrap();

    let topo_ctx = TopologyRefreshContext {
        topology_utils: &topology_utils,
        initial_host_spec: &ctx.initial_host_spec,
        instance_template: &ctx.instance_template,
        core_services: ctx.core_services,
        cluster_id: &ctx.cluster_id,
        refresh_rate_ns: ctx.refresh_rate_ns,
        dialect: ctx.dialect,
        request_to_update: &ctx.request_to_update,
        topology_updated_notify: &ctx.topology_updated_notify,
        topology_generation: &ctx.topology_generation,
    };

    let mut monitoring_conn: Option<Box<dyn MonitoringConnection>> = None;
    let mut submitted_nodes: HashSet<String> = HashSet::new();
    let mut node_handles: Vec<JoinHandle<()>> = Vec::new();
    let mut upgrade_handle: Option<JoinHandle<Result<Box<dyn MonitoringConnection>, PluginError>>> =
        None;

    log::debug!(
        "[ClusterTopologyMonitor] starting monitor loop for cluster '{}' (initial host: {})",
        ctx.cluster_id,
        ctx.initial_host_spec.host
    );

    while !ctx.stopped.load(Ordering::SeqCst) {
        *ctx.last_activity.lock() = Instant::now();

        // Check if a reset was requested (e.g., from a MonitorResetEvent).
        // When set, stop all in-flight node workers and clear local state so
        // the next iteration starts fresh. We await termination of all node
        // threads to ensure connections are handed off before spawning new ones.
        if ctx.shared.reset_requested.swap(false, Ordering::SeqCst) {
            log::debug!(
                "[ClusterTopologyMonitor] processing reset for cluster '{}'",
                ctx.cluster_id
            );
            ctx.shared.node_threads_stop.store(true, Ordering::SeqCst);
            for handle in node_handles.drain(..) {
                let _ = handle.await;
            }
            if let Some(handle) = upgrade_handle.take() {
                handle.abort();
            }
            monitoring_conn = None;
            submitted_nodes.clear();
            ctx.shared.node_threads_stop.store(false, Ordering::SeqCst);
            continue;
        }

        if monitoring_conn.is_none() {
            // ─── PANIC MODE ─────────────────────────────────────────────

            // Consume any pending drop_monitoring_connection flag so it doesn't
            // persist and cause a spurious re-entry into panic mode once we
            // transition back to regular mode.
            ctx.shared
                .drop_monitoring_connection
                .store(false, Ordering::SeqCst);

            if submitted_nodes.is_empty() {
                log::debug!("[ClusterTopologyMonitor] entering panic mode, spawning node workers");

                ctx.shared.node_threads_stop.store(false, Ordering::SeqCst);
                *ctx.shared.node_threads_writer.lock() = None;
                *ctx.shared.node_threads_latest_topology.lock() = None;

                let mut hosts = get_stored_hosts_static(ctx.core_services, &ctx.cluster_id);

                if hosts.is_none() {
                    // No cached topology. Try connecting to initial host.
                    if let Some((conn, fetched_hosts)) = open_any_connection_and_update_topology(
                        &ctx.connect_fn,
                        &ctx.props,
                        &topo_ctx,
                        &ctx.shared,
                    )
                    .await
                    {
                        monitoring_conn = Some(conn);
                        hosts = fetched_hosts;
                    }
                }

                // If we got a monitoring connection, skip node workers.
                if monitoring_conn.is_some() {
                    continue;
                }

                let hosts = hosts.unwrap_or_else(|| vec![ctx.initial_host_spec.clone()]);

                // Signal existing workers to stop and await them so they can
                // hand off their connections before we spawn new workers.
                ctx.shared.node_threads_stop.store(true, Ordering::SeqCst);
                for handle in node_handles.drain(..) {
                    let _ = handle.await;
                }
                ctx.shared.node_threads_stop.store(false, Ordering::SeqCst);

                let baseline_writer = ctx.shared.last_known_writer.lock().clone();
                for host in &hosts {
                    if submitted_nodes.contains(&host.host) {
                        continue;
                    }

                    let worker = NodeMonitoringWorker {
                        host_spec: host.clone(),
                        baseline_writer: baseline_writer.clone(),
                        some_regions_inaccessible: false,
                        props: ctx.props.clone(),
                        initial_host_spec: ctx.initial_host_spec.clone(),
                        instance_template: ctx.instance_template.clone(),
                        dialect: ctx.dialect,
                        connect_fn: ctx.connect_fn.clone(),
                        shared: Arc::clone(&ctx.shared),
                        topology_utils_info: topology_info,
                        core_services: ctx.core_services,
                        cluster_id: ctx.cluster_id.clone(),
                        refresh_rate_ns: ctx.refresh_rate_ns,
                        topology_generation: Arc::clone(&ctx.topology_generation),
                        request_to_update: Arc::clone(&ctx.request_to_update),
                        topology_updated_notify: Arc::clone(&ctx.topology_updated_notify),
                    };

                    let handle = tokio::spawn(worker.run());
                    node_handles.push(handle);
                    submitted_nodes.insert(host.host.clone());
                }
            } else {
                let writer_found = ctx.shared.node_threads_writer.lock().take();
                if let Some(writer_host) = writer_found {
                    log::debug!(
                        "[ClusterTopologyMonitor] writer found by node worker: {}",
                        writer_host.host
                    );

                    *ctx.shared.writer_host_spec.lock() = Some(writer_host.clone());
                    *ctx.shared.last_known_writer.lock() = Some(writer_host.clone());
                    ctx.shared.high_refresh_rate_end_ns.store(
                        nanos_since_start() + HIGH_REFRESH_PERIOD_AFTER_PANIC_NS,
                        Ordering::SeqCst,
                    );

                    ctx.shared.node_threads_stop.store(true, Ordering::SeqCst);
                    for handle in node_handles.drain(..) {
                        let _ = handle.await;
                    }
                    submitted_nodes.clear();
                    ctx.shared.reader_topologies_by_id.lock().clear();
                    ctx.shared.completed_one_cycle.lock().clear();
                    ctx.shared
                        .stable_topologies_start_ns
                        .store(0, Ordering::SeqCst);

                    // Pick the best harvested connection: prefer the writer, fall back to any available.
                    let selected = select_best_connection(&ctx.shared, &writer_host);
                    match selected {
                        Some(conn) => {
                            monitoring_conn = Some(conn);
                        }
                        None => {
                            // No harvested connection available, open a new one.
                            if let Ok(conn) = (ctx.connect_fn)(writer_host, ctx.props.clone()).await
                            {
                                monitoring_conn = Some(conn);
                            }
                        }
                    }

                    // Drop any remaining harvested connections that were not selected.
                    ctx.shared.node_threads_connections.lock().clear();
                    continue;
                }

                let new_topology = ctx.shared.node_threads_latest_topology.lock().clone();
                if let Some(hosts) = new_topology {
                    let baseline_writer = ctx.shared.last_known_writer.lock().clone();
                    for host in &hosts {
                        if submitted_nodes.contains(&host.host) {
                            continue;
                        }

                        let worker = NodeMonitoringWorker {
                            host_spec: host.clone(),
                            baseline_writer: baseline_writer.clone(),
                            some_regions_inaccessible: false,
                            props: ctx.props.clone(),
                            initial_host_spec: ctx.initial_host_spec.clone(),
                            instance_template: ctx.instance_template.clone(),
                            dialect: ctx.dialect,
                            connect_fn: ctx.connect_fn.clone(),
                            shared: Arc::clone(&ctx.shared),
                            topology_utils_info: topology_info,
                            core_services: ctx.core_services,
                            cluster_id: ctx.cluster_id.clone(),
                            refresh_rate_ns: ctx.refresh_rate_ns,
                            topology_generation: Arc::clone(&ctx.topology_generation),
                            request_to_update: Arc::clone(&ctx.request_to_update),
                            topology_updated_notify: Arc::clone(&ctx.topology_updated_notify),
                        };

                        let handle = tokio::spawn(worker.run());
                        node_handles.push(handle);
                        submitted_nodes.insert(host.host.clone());
                    }
                }
            }

            let stable_exit = check_stable_reader_topologies(&ctx, &submitted_nodes);

            if stable_exit {
                ctx.shared.node_threads_stop.store(true, Ordering::SeqCst);
                for handle in node_handles.drain(..) {
                    let _ = handle.await;
                }

                let writer_spec = ctx.shared.writer_host_spec.lock().clone();
                let selected = select_best_connection(
                    &ctx.shared,
                    writer_spec.as_ref().unwrap_or(&ctx.initial_host_spec),
                );
                ctx.shared.node_threads_connections.lock().clear();

                if let Some(conn) = selected {
                    monitoring_conn = Some(conn);
                }

                submitted_nodes.clear();
                ctx.shared.reader_topologies_by_id.lock().clear();
                ctx.shared.completed_one_cycle.lock().clear();
                ctx.shared
                    .stable_topologies_start_ns
                    .store(0, Ordering::SeqCst);
                continue;
            }

            delay(
                true,
                ctx.high_refresh_rate_ns,
                ctx.refresh_rate_ns,
                &ctx.stopped,
                &ctx.request_to_update,
                &ctx.wake_notify,
                &ctx.shared,
            )
            .await;
        } else {
            // ─── REGULAR MODE ───────────────────────────────────────────

            // Check if force_refresh requested panic mode entry BEFORE doing any work.
            if ctx
                .shared
                .drop_monitoring_connection
                .swap(false, Ordering::SeqCst)
            {
                log::debug!(
                    "[ClusterTopologyMonitor] dropping monitoring connection for writer verification"
                );
                monitoring_conn = None;
                *ctx.shared.writer_host_spec.lock() = None;
                if let Some(handle) = upgrade_handle.take() {
                    handle.abort();
                }
                continue;
            }

            if !submitted_nodes.is_empty() {
                ctx.shared.node_threads_stop.store(true, Ordering::SeqCst);
                for handle in node_handles.drain(..) {
                    handle.abort();
                }
                submitted_nodes.clear();
                ctx.shared.reader_topologies_by_id.lock().clear();
                ctx.shared.completed_one_cycle.lock().clear();
                ctx.shared
                    .stable_topologies_start_ns
                    .store(0, Ordering::SeqCst);
            }

            let conn = monitoring_conn.as_mut().unwrap();
            let fetch_result = fetch_topology_and_update_cache(conn.as_mut(), &topo_ctx).await;

            match fetch_result {
                Some(hosts) => {
                    if let Some(writer) = hosts.iter().find(|h| h.role == HostRole::Writer).cloned()
                    {
                        *ctx.shared.last_known_writer.lock() = Some(writer.clone());

                        // Attempt connection upgrade: if current monitoring connection
                        // is not to the writer, spawn a background task to connect to it.
                        if upgrade_handle.is_none() {
                            let current_writer_host = ctx.shared.writer_host_spec.lock().clone();
                            let should_upgrade = current_writer_host
                                .as_ref()
                                .is_none_or(|w| w.host != writer.host || w.port != writer.port);
                            if should_upgrade {
                                let connect_fn = ctx.connect_fn.clone();
                                let writer_clone = writer.clone();
                                let props_clone = ctx.props.clone();
                                upgrade_handle = Some(tokio::spawn(async move {
                                    connect_with_timeout(&connect_fn, writer_clone, &props_clone)
                                        .await
                                }));
                            }
                        }
                    }

                    // Check if upgrade task completed.
                    if upgrade_handle.as_ref().is_some_and(|h| h.is_finished())
                        && let Some(handle) = upgrade_handle.take()
                    {
                        match handle.await {
                            Ok(Ok(conn)) => {
                                log::debug!(
                                    "[ClusterTopologyMonitor] upgraded monitoring connection to writer"
                                );
                                monitoring_conn = Some(conn);
                                let writer = ctx.shared.last_known_writer.lock().clone();
                                if let Some(w) = writer {
                                    *ctx.shared.writer_host_spec.lock() = Some(w);
                                }
                            }
                            _ => {
                                // Upgrade failed, will retry next cycle.
                            }
                        }
                    }

                    let high_end = ctx.shared.high_refresh_rate_end_ns.load(Ordering::SeqCst);
                    if high_end > 0 && nanos_since_start() > high_end {
                        ctx.shared
                            .high_refresh_rate_end_ns
                            .store(0, Ordering::SeqCst);
                    }

                    delay(
                        false,
                        ctx.high_refresh_rate_ns,
                        ctx.refresh_rate_ns,
                        &ctx.stopped,
                        &ctx.request_to_update,
                        &ctx.wake_notify,
                        &ctx.shared,
                    )
                    .await;
                }
                None => {
                    log::debug!(
                        "[ClusterTopologyMonitor] monitoring connection lost, entering panic mode"
                    );
                    monitoring_conn = None;
                    *ctx.shared.writer_host_spec.lock() = None;
                    if let Some(handle) = upgrade_handle.take() {
                        handle.abort();
                    }
                }
            }
        }
    }

    ctx.shared.node_threads_stop.store(true, Ordering::SeqCst);
    for handle in node_handles.drain(..) {
        handle.abort();
    }
    if let Some(handle) = upgrade_handle.take() {
        handle.abort();
    }
    drop(monitoring_conn);

    log::debug!(
        "[ClusterTopologyMonitor] monitor loop stopped for cluster '{}'",
        ctx.cluster_id
    );
}

// ─── Loop helper functions ────────────────────────────────────────────────────

fn get_stored_hosts_static(
    core_services: &CoreServicesContainer,
    cluster_id: &str,
) -> Option<Vec<HostSpec>> {
    core_services
        .storage_service
        .get_cluster_topology(cluster_id, false)
        .map(|t| t.hosts)
}

/// Attempt to open a connection to the initial host and fetch topology.
/// If the initial host is the writer, sets writer state and returns the
/// connection for use as the monitoring connection. Otherwise returns None
/// and lets the caller fall through to node-worker-based discovery.
async fn open_any_connection_and_update_topology(
    connect_fn: &MonitoringConnectFn,
    props: &Properties,
    topo_ctx: &TopologyRefreshContext<'_>,
    shared: &MonitorSharedState,
) -> Option<(Box<dyn MonitoringConnection>, Option<Vec<HostSpec>>)> {
    let mut conn =
        match connect_with_timeout(connect_fn, topo_ctx.initial_host_spec.clone(), props).await {
            Ok(c) => c,
            Err(_) => return None,
        };

    log::debug!(
        "[ClusterTopologyMonitor] opened connection to {}",
        topo_ctx.initial_host_spec.host
    );

    // Check if connected instance is the writer.
    let is_writer = conn
        .is_writer_instance(topo_ctx.topology_utils)
        .await
        .unwrap_or(false);

    if is_writer {
        let role_confirmed = conn
            .host_role(topo_ctx.dialect)
            .await
            .map(|r| r == HostRole::Writer)
            .unwrap_or(false);

        if role_confirmed {
            if rds_utils::is_rds_instance(&topo_ctx.initial_host_spec.host) {
                *shared.writer_host_spec.lock() = Some(topo_ctx.initial_host_spec.clone());
                *shared.last_known_writer.lock() = Some(topo_ctx.initial_host_spec.clone());
                log::debug!(
                    "[ClusterTopologyMonitor] connection is writer: {}",
                    topo_ctx.initial_host_spec.host
                );
            } else if let Ok(Some((instance_id, _instance_name))) =
                conn.host_id(topo_ctx.dialect).await
            {
                let writer_host = HostSpec::new(
                    instance_id,
                    topo_ctx.initial_host_spec.host.clone(),
                    topo_ctx.initial_host_spec.port,
                    HostRole::Writer,
                    0,
                );
                *shared.writer_host_spec.lock() = Some(writer_host.clone());
                *shared.last_known_writer.lock() = Some(writer_host);
                log::debug!(
                    "[ClusterTopologyMonitor] connection is writer (non-RDS): {}",
                    topo_ctx.initial_host_spec.host
                );
            }
        }
    }

    // Fetch topology using this connection.
    let hosts = match conn
        .query_for_topology(
            topo_ctx.topology_utils,
            topo_ctx.initial_host_spec,
            topo_ctx.instance_template,
        )
        .await
    {
        Ok(Some(hosts)) if !hosts.is_empty() => {
            // If we haven't identified the writer yet (non-RDS host), derive it from topology.
            if shared.writer_host_spec.lock().is_none()
                && let Some(writer) = hosts.iter().find(|h| h.role == HostRole::Writer)
            {
                *shared.writer_host_spec.lock() = Some(writer.clone());
                *shared.last_known_writer.lock() = Some(writer.clone());
                log::debug!(
                    "[ClusterTopologyMonitor] writer derived from topology: {}",
                    writer.host
                );
            }

            let ttl = Duration::from_nanos(topo_ctx.refresh_rate_ns);
            topo_ctx.core_services.storage_service.set_cluster_topology(
                topo_ctx.cluster_id.to_string(),
                ClusterTopology {
                    hosts: hosts.clone(),
                },
                ttl,
            );
            topo_ctx.topology_generation.fetch_add(1, Ordering::SeqCst);
            topo_ctx.request_to_update.store(false, Ordering::SeqCst);
            topo_ctx.topology_updated_notify.notify_waiters();
            Some(hosts)
        }
        _ => None,
    };

    Some((conn, hosts))
}

/// Select the best harvested connection from node workers.
/// Prefers the writer connection; falls back to any available connection.
fn select_best_connection(
    shared: &MonitorSharedState,
    writer_host: &HostSpec,
) -> Option<Box<dyn MonitoringConnection>> {
    let mut connections = shared.node_threads_connections.lock();
    if connections.is_empty() {
        return None;
    }

    // Prefer the writer connection.
    if let Some((_host_spec, conn)) = connections.remove(&writer_host.host) {
        return Some(conn);
    }

    // Fall back to any available connection.
    let first_key = connections.keys().next().cloned();
    if let Some(key) = first_key
        && let Some((_host_spec, conn)) = connections.remove(&key)
    {
        return Some(conn);
    }

    None
}

/// Mark hosts as AVAILABLE or NOT_AVAILABLE based on whether a node worker
/// successfully fetched topology from them (i.e. their host_id is present
/// in reader_topologies_by_id).
fn update_hosts_availability(hosts: &[HostSpec], shared: &MonitorSharedState) {
    let reader_topologies = shared.reader_topologies_by_id.lock();
    for host in hosts {
        if reader_topologies.contains_key(&host.host_id) {
            host.set_availability(HostAvailability::Available);
        } else {
            host.set_availability(HostAvailability::NotAvailable);
        }
    }
}
async fn fetch_topology_and_update_cache(
    conn: &mut dyn MonitoringConnection,
    topo_ctx: &TopologyRefreshContext<'_>,
) -> Option<Vec<HostSpec>> {
    match conn
        .query_for_topology(
            topo_ctx.topology_utils,
            topo_ctx.initial_host_spec,
            topo_ctx.instance_template,
        )
        .await
    {
        Ok(Some(hosts)) if !hosts.is_empty() => {
            let ttl = Duration::from_nanos(topo_ctx.refresh_rate_ns);
            topo_ctx.core_services.storage_service.set_cluster_topology(
                topo_ctx.cluster_id.to_string(),
                ClusterTopology {
                    hosts: hosts.clone(),
                },
                ttl,
            );
            topo_ctx.topology_generation.fetch_add(1, Ordering::SeqCst);
            topo_ctx.request_to_update.store(false, Ordering::SeqCst);
            topo_ctx.topology_updated_notify.notify_waiters();
            Some(hosts)
        }
        Ok(_) => {
            // Empty or None topology result — treat as a successful query that
            // returned no useful data. The connection is still alive so return
            // Some to avoid triggering panic mode, but do NOT increment
            // topology_generation or notify waiters — no actual topology update
            // occurred and force_refresh callers should not unblock with stale data.
            Some(Vec::new())
        }
        Err(e) => {
            let info = e.error_info();
            let category = match info.sql_state.as_deref() {
                Some(sql_state) => {
                    crate::error_manager::classify(topo_ctx.dialect, sql_state, info.error_code)
                }
                None => ErrorCategory::Network,
            };
            if category != ErrorCategory::Network {
                log::warn!(
                    "[ClusterTopologyMonitor] non-network error fetching topology: {}",
                    e
                );
            }
            None
        }
    }
}

fn check_stable_reader_topologies(
    ctx: &MonitorLoopContext,
    submitted_nodes: &HashSet<String>,
) -> bool {
    let core_services = ctx.core_services;
    let cluster_id = &ctx.cluster_id;
    let refresh_rate_ns = ctx.refresh_rate_ns;
    let shared = &ctx.shared;
    let topology_generation = &ctx.topology_generation;
    let request_to_update = &ctx.request_to_update;
    let topology_updated_notify = &ctx.topology_updated_notify;

    // Lock ordering: always acquire completed_one_cycle (B) before
    // reader_topologies_by_id (A) to match the order used by NodeMonitoringWorker.

    let stored_hosts = core_services
        .storage_service
        .get_cluster_topology(cluster_id, false)
        .map(|t| t.hosts);
    let Some(hosts) = stored_hosts else {
        shared.stable_topologies_start_ns.store(0, Ordering::SeqCst);
        return false;
    };

    // Only check hosts we are actually monitoring (those submitted as node workers).
    // This prevents unmonitored hosts (e.g., in inaccessible regions) from blocking
    // stable topology detection.
    let monitored_host_ids: Vec<&String> = hosts
        .iter()
        .filter(|h| submitted_nodes.contains(&h.host))
        .map(|h| &h.host_id)
        .collect();

    if monitored_host_ids.is_empty() {
        shared.stable_topologies_start_ns.store(0, Ordering::SeqCst);
        return false;
    }

    // Acquire completed_one_cycle (B) first.
    let completed = shared.completed_one_cycle.lock();
    for host_id in &monitored_host_ids {
        if !completed.contains(*host_id) {
            shared.stable_topologies_start_ns.store(0, Ordering::SeqCst);
            return false;
        }
    }
    drop(completed);

    // Now acquire reader_topologies_by_id (A) — no inversion since B is released.
    let reader_topologies = shared.reader_topologies_by_id.lock();
    if reader_topologies.is_empty() {
        shared.stable_topologies_start_ns.store(0, Ordering::SeqCst);
        return false;
    }

    let topologies: Vec<&Vec<HostSpec>> = reader_topologies.values().collect();
    if topologies.is_empty() {
        shared.stable_topologies_start_ns.store(0, Ordering::SeqCst);
        return false;
    }

    let reference = topologies[0];
    let all_match = topologies.iter().skip(1).all(|t| {
        if t.len() != reference.len() {
            return false;
        }
        t.iter().zip(reference.iter()).all(|(a, b)| {
            a.host == b.host
                && a.port == b.port
                && a.role == b.role
                && a.availability() == b.availability()
        })
    });

    if !all_match {
        shared.stable_topologies_start_ns.store(0, Ordering::SeqCst);
        return false;
    }

    let stable_hosts = reader_topologies.values().next().cloned();
    drop(reader_topologies);

    let start = shared.stable_topologies_start_ns.load(Ordering::SeqCst);
    if start == 0 {
        shared
            .stable_topologies_start_ns
            .store(nanos_since_start(), Ordering::SeqCst);
        return false;
    }

    if nanos_since_start() > start + STABLE_TOPOLOGIES_DURATION_NS {
        shared.stable_topologies_start_ns.store(0, Ordering::SeqCst);

        if let Some(hosts) = stable_hosts {
            if shared.node_threads_connections.lock().is_empty() {
                return false;
            }

            log::debug!(
                "[ClusterTopologyMonitor] stable reader topology detected ({} hosts), accepting",
                hosts.len()
            );

            update_hosts_availability(&hosts, shared);

            let ttl = Duration::from_nanos(refresh_rate_ns);
            core_services.storage_service.set_cluster_topology(
                cluster_id.to_string(),
                ClusterTopology {
                    hosts: hosts.clone(),
                },
                ttl,
            );
            topology_generation.fetch_add(1, Ordering::SeqCst);
            request_to_update.store(false, Ordering::SeqCst);
            topology_updated_notify.notify_waiters();

            return true;
        }
    }

    false
}

async fn delay(
    use_high_rate: bool,
    high_refresh_rate_ns: u64,
    refresh_rate_ns: u64,
    stopped: &AtomicBool,
    request_to_update: &AtomicBool,
    wake_notify: &Notify,
    shared: &MonitorSharedState,
) {
    if stopped.load(Ordering::SeqCst) {
        return;
    }

    let mut use_high = use_high_rate;

    let high_end = shared.high_refresh_rate_end_ns.load(Ordering::SeqCst);
    if high_end > 0 && nanos_since_start() < high_end {
        use_high = true;
    }

    if request_to_update.load(Ordering::SeqCst) {
        use_high = true;
    }

    let delay_ns = if use_high {
        high_refresh_rate_ns
    } else {
        refresh_rate_ns
    };
    let delay_duration = Duration::from_nanos(delay_ns);

    tokio::select! {
        _ = tokio::time::sleep(delay_duration) => {}
        _ = wake_notify.notified() => {}
    }
}

// ─── NodeMonitoringWorker ─────────────────────────────────────────────────────

struct NodeMonitoringWorker {
    host_spec: HostSpec,
    baseline_writer: Option<HostSpec>,
    some_regions_inaccessible: bool,
    props: Properties,
    initial_host_spec: HostSpec,
    instance_template: HostSpec,
    dialect: DatabaseDialect,
    connect_fn: MonitoringConnectFn,
    shared: Arc<MonitorSharedState>,
    topology_utils_info: Option<crate::database_dialect::TopologyInfo>,
    core_services: &'static CoreServicesContainer,
    cluster_id: String,
    refresh_rate_ns: u64,
    topology_generation: Arc<AtomicU64>,
    request_to_update: Arc<AtomicBool>,
    topology_updated_notify: Arc<Notify>,
}

impl NodeMonitoringWorker {
    async fn run(self) {
        let mut connection_attempts: u32 = 0;
        let mut writer_changed = false;
        let mut conn: Option<Box<dyn MonitoringConnection>> = None;

        let topology_utils = self.topology_utils_info.map(AuroraTopologyUtils::new);

        loop {
            if self.shared.node_threads_stop.load(Ordering::SeqCst) {
                break;
            }

            if conn.is_none() {
                conn = match connect_with_timeout(
                    &self.connect_fn,
                    self.host_spec.clone(),
                    &self.props,
                )
                .await
                {
                    Ok(c) => {
                        connection_attempts = 0;
                        Some(c)
                    }
                    Err(e) => {
                        let category = classify_error(self.dialect, &e);

                        if is_unresolvable_due_to_misconfiguration(
                            &self.instance_template,
                            &self.initial_host_spec,
                            &e,
                        ) {
                            self.shared.record_fatal_error(format!(
                                "Cannot resolve instance host for '{}'. \
                                 Set 'clusterInstanceHostPattern' to a pattern containing '?'.",
                                self.initial_host_spec.host
                            ));
                            self.topology_updated_notify.notify_waiters();
                            break;
                        }

                        if category == ErrorCategory::Login {
                            log::warn!(
                                "[NodeMonitoringWorker] login error connecting to {}, exiting",
                                self.host_spec.host
                            );
                            break;
                        } else if category == ErrorCategory::Network {
                            tokio::time::sleep(Duration::from_millis(NODE_WORKER_POLL_MS)).await;
                        } else {
                            let backoff = calculate_backoff_with_jitter(connection_attempts);
                            connection_attempts += 1;
                            tokio::time::sleep(Duration::from_millis(backoff)).await;
                        }

                        self.shared
                            .completed_one_cycle
                            .lock()
                            .insert(self.host_spec.host_id.clone());
                        self.shared
                            .reader_topologies_by_id
                            .lock()
                            .remove(&self.host_spec.host_id);
                        continue;
                    }
                };
            }

            if self.shared.node_threads_stop.load(Ordering::SeqCst) {
                break;
            }

            let Some(ref utils) = topology_utils else {
                break;
            };

            let c = conn.as_mut().unwrap();

            let is_writer = match c.is_writer_instance(utils).await {
                Ok(is_w) => is_w,
                Err(e) => {
                    let category = classify_error(self.dialect, &e);
                    if category == ErrorCategory::Login || category == ErrorCategory::None {
                        // Login errors are fatal. Unclassified errors (e.g., syntax errors
                        // from a misconfigured writer query) are also fatal — retrying would
                        // loop forever.
                        log::warn!(
                            "[NodeMonitoringWorker] fatal error in is_writer_instance for {}: {}",
                            self.host_spec.host,
                            e
                        );
                        conn = None;
                        break;
                    }
                    conn = None;
                    self.shared
                        .completed_one_cycle
                        .lock()
                        .insert(self.host_spec.host_id.clone());
                    self.shared
                        .reader_topologies_by_id
                        .lock()
                        .remove(&self.host_spec.host_id);
                    continue;
                }
            };

            if is_writer {
                let role_confirmed = match conn.as_mut().unwrap().host_role(self.dialect).await {
                    Ok(role) => role == HostRole::Writer,
                    Err(_) => {
                        conn = None;
                        self.shared
                            .completed_one_cycle
                            .lock()
                            .insert(self.host_spec.host_id.clone());
                        continue;
                    }
                };

                if role_confirmed {
                    let claimed = {
                        let mut writer_lock = self.shared.node_threads_writer.lock();
                        if writer_lock.is_none() {
                            *writer_lock = Some(self.host_spec.clone());
                            true
                        } else {
                            false
                        }
                    };

                    if claimed {
                        log::debug!(
                            "[NodeMonitoringWorker] detected writer: {}",
                            self.host_spec.host
                        );

                        if let Ok(Some(hosts)) = conn
                            .as_mut()
                            .unwrap()
                            .query_for_topology(
                                utils,
                                &self.initial_host_spec,
                                &self.instance_template,
                            )
                            .await
                        {
                            *self.shared.node_threads_latest_topology.lock() = Some(hosts);
                        }

                        self.shared.node_threads_stop.store(true, Ordering::SeqCst);
                    }
                    break;
                }
            }

            if self.shared.node_threads_writer.lock().is_none() {
                self.reader_fetch_topology(conn.as_mut().unwrap(), utils, &mut writer_changed)
                    .await;
            }

            self.shared
                .completed_one_cycle
                .lock()
                .insert(self.host_spec.host_id.clone());

            tokio::time::sleep(Duration::from_millis(NODE_WORKER_POLL_MS)).await;

            if self.shared.node_threads_stop.load(Ordering::SeqCst) {
                break;
            }
        }

        self.shared
            .completed_one_cycle
            .lock()
            .insert(self.host_spec.host_id.clone());
        self.shared
            .reader_topologies_by_id
            .lock()
            .remove(&self.host_spec.host_id);

        // Hand off the live connection to the main loop for reuse.
        if let Some(c) = conn {
            self.shared
                .node_threads_connections
                .lock()
                .insert(self.host_spec.host.clone(), (self.host_spec.clone(), c));
        }
    }

    async fn reader_fetch_topology(
        &self,
        conn: &mut Box<dyn MonitoringConnection>,
        topology_utils: &dyn TopologyUtils,
        writer_changed: &mut bool,
    ) {
        let hosts = match conn
            .query_for_topology(
                topology_utils,
                &self.initial_host_spec,
                &self.instance_template,
            )
            .await
        {
            Ok(Some(h)) if !h.is_empty() => h,
            _ => return,
        };

        *self.shared.node_threads_latest_topology.lock() = Some(hosts.clone());
        self.shared
            .reader_topologies_by_id
            .lock()
            .insert(self.host_spec.host_id.clone(), hosts.clone());

        if *writer_changed {
            update_hosts_availability(&hosts, &self.shared);

            let ttl = Duration::from_nanos(self.refresh_rate_ns);
            self.core_services.storage_service.set_cluster_topology(
                self.cluster_id.clone(),
                ClusterTopology {
                    hosts: hosts.clone(),
                },
                ttl,
            );
            self.topology_generation.fetch_add(1, Ordering::SeqCst);
            self.request_to_update.store(false, Ordering::SeqCst);
            self.topology_updated_notify.notify_waiters();
            return;
        }

        let latest_writer = hosts.iter().find(|h| h.role == HostRole::Writer);
        if let (Some(latest), Some(baseline)) = (latest_writer, &self.baseline_writer)
            && (latest.host != baseline.host || latest.port != baseline.port)
        {
            *writer_changed = true;
            log::debug!(
                "[NodeMonitoringWorker] reader detected writer change: {} -> {}",
                baseline.host,
                latest.host
            );

            // Update host availability based on which nodes have reported topology.
            update_hosts_availability(&hosts, &self.shared);

            // Update the topology cache so waiting callers see the change immediately.
            let ttl = Duration::from_nanos(self.refresh_rate_ns);
            self.core_services.storage_service.set_cluster_topology(
                self.cluster_id.clone(),
                ClusterTopology {
                    hosts: hosts.clone(),
                },
                ttl,
            );
            self.topology_generation.fetch_add(1, Ordering::SeqCst);
            self.request_to_update.store(false, Ordering::SeqCst);
            self.topology_updated_notify.notify_waiters();

            // Signal the main loop that the writer has changed so it can exit
            // panic mode. Only do this when some regions are inaccessible — in
            // that case no node thread may be able to reach the new writer to
            // confirm via is_writer_instance(), so reader-observed writer changes
            // are the only fast way to exit panic mode. When all regions are
            // accessible, let the standard exit path run (the node thread
            // connecting to the new writer will verify directly).
            if self.some_regions_inaccessible {
                let mut writer_lock = self.shared.node_threads_writer.lock();
                if writer_lock.is_none() {
                    *writer_lock = Some(latest.clone());
                    drop(writer_lock);
                    self.shared.node_threads_stop.store(true, Ordering::SeqCst);
                }
            }
        }
    }
}

// ─── Utility functions ────────────────────────────────────────────────────────

fn nanos_since_start() -> u64 {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    let start = START.get_or_init(Instant::now);
    start.elapsed().as_nanos() as u64
}

fn calculate_backoff_with_jitter(attempt: u32) -> u64 {
    let exp = attempt.min(6);
    let backoff = INITIAL_BACKOFF_MS * 2u64.pow(exp);
    let backoff = backoff.min(MAX_BACKOFF_MS);
    let jitter_factor = 0.5 + rand::rng().random::<f64>() * 0.5;
    (backoff as f64 * jitter_factor) as u64
}

fn classify_error(dialect: DatabaseDialect, error: &PluginError) -> ErrorCategory {
    let info = error.error_info();
    match info.sql_state.as_deref() {
        Some(sql_state) => crate::error_manager::classify(dialect, sql_state, info.error_code),
        None => ErrorCategory::Network,
    }
}

/// Returns true if the error is a DNS failure caused by a missing `clusterInstanceHostPattern`
/// (instance template is bare "?" and the initial host is not a recognized RDS endpoint).
fn is_unresolvable_due_to_misconfiguration(
    instance_template: &HostSpec,
    initial_host_spec: &HostSpec,
    error: &PluginError,
) -> bool {
    if instance_template.host != "?" {
        return false;
    }
    if rds_utils::is_rds_dns(&initial_host_spec.host) {
        return false;
    }
    let err_msg = error.to_string().to_lowercase();
    err_msg.contains("resolve")
        || err_msg.contains("dns")
        || err_msg.contains("unknown host")
        || err_msg.contains("name or service not known")
        || err_msg.contains("no such host")
        || err_msg.contains("getaddrinfo")
}

async fn connect_with_timeout(
    connect_fn: &MonitoringConnectFn,
    host_spec: HostSpec,
    props: &Properties,
) -> Result<Box<dyn MonitoringConnection>, PluginError> {
    let timeout_ms = props
        .get("connectTimeout")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(5000);

    match tokio::time::timeout(
        Duration::from_millis(timeout_ms),
        (connect_fn)(host_spec, props.clone()),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => Err(PluginError::timeout("monitoring connection timed out")),
    }
}

/// Builds monitoring-specific properties by stripping `topology-monitoring-` prefixed
/// overrides and applying a default 5s connect timeout.
fn build_monitoring_properties(props: &Properties) -> Properties {
    let mut monitoring_props = props.clone();

    let overrides: Vec<(String, String)> = props
        .iter()
        .filter(|(k, _)| k.starts_with(MONITORING_PROPERTY_PREFIX))
        .map(|(k, v)| {
            let stripped_key = k[MONITORING_PROPERTY_PREFIX.len()..].to_string();
            (stripped_key, v.to_string())
        })
        .collect();

    let prefixed_keys: Vec<String> = props
        .iter()
        .filter(|(k, _)| k.starts_with(MONITORING_PROPERTY_PREFIX))
        .map(|(k, _)| k.to_string())
        .collect();
    for key in prefixed_keys {
        monitoring_props.remove(&key);
    }

    for (key, value) in overrides {
        monitoring_props.set(key, value);
    }

    if monitoring_props.get("connectTimeout").is_none() {
        monitoring_props.set("connectTimeout", DEFAULT_MONITORING_CONNECT_TIMEOUT_MS);
    }

    monitoring_props
}
