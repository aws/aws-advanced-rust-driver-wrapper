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
//! and writes results to the [`StorageService`](crate::storage::StorageService). Managed by [`MonitorService`](crate::monitoring::MonitorService)
//! for lifecycle (expiration, stuck detection, cleanup).
//!
//! Operates in two modes:
//! - Regular mode: connected to a verified writer, periodically refreshes topology.
//! - Panic mode: writer connection lost, spawns node workers that race to find
//!   a new writer across all cluster instances.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use parking_lot::Mutex;
use rand::RngExt;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;

use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::DatabaseDialect;
use crate::errors::Error;
use crate::events::EventEnvelope;
use crate::host_info::{HostAvailability, HostRole, HostSpec};
use crate::host_list_provider::cluster_topology_monitor::{
    ClusterTopology, ClusterTopologyMonitor,
};
use crate::host_list_provider::topology_utils::TopologyUtils;
use crate::monitoring::monitor::{Monitor, MonitorState};
use crate::properties::Properties;
use crate::property_definition;
use crate::rds_utils;

use super::aurora_topology_utils::AuroraTopologyUtils;

// ─── Constants ────────────────────────────────────────────────────────────────

const HIGH_REFRESH_PERIOD_AFTER_PANIC_NS: u64 = 30_000_000_000;
/// How long stored topology stays usable without a refresh. Kept well above the refresh
/// rate so a monitor that is replaced, or idle between refreshes, does not leave the next
/// failover with nothing but the initial host to probe.
pub(crate) const TOPOLOGY_CACHE_TTL: Duration = Duration::from_secs(5 * 60);
/// How long reader-reported topologies must agree before the monitor accepts one without
/// ever having seen a writer.
const STABLE_TOPOLOGIES_DURATION_NS: u64 = 15_000_000_000;
/// The same window for a cluster whose topology spans regions. A cross-region reader set
/// takes longer to converge — more nodes, replication lag, and cross-region query latency —
/// so a shorter window risks accepting a topology that is still settling.
const GLOBAL_STABLE_TOPOLOGIES_DURATION_NS: u64 = 30_000_000_000;
const INITIAL_BACKOFF_MS: u64 = 100;
const MAX_BACKOFF_MS: u64 = 10_000;
const NODE_WORKER_POLL_MS: u64 = 100;
use crate::property_definition::TOPOLOGY_MONITORING_PREFIX as MONITORING_PROPERTY_PREFIX;
use crate::property_definition::{CONNECT_TIMEOUT, SOCKET_TIMEOUT};
const DEFAULT_MONITORING_CONNECT_TIMEOUT_MS: &str = "5000";
const DEFAULT_MONITORING_SOCKET_TIMEOUT_MS: &str = "5000";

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
    ) -> Result<Option<Vec<HostSpec>>, Error>;

    async fn is_writer_instance(
        &mut self,
        topology_utils: &dyn TopologyUtils,
    ) -> Result<bool, Error>;

    async fn host_role(&mut self, dialect: DatabaseDialect) -> Result<HostRole, Error>;

    async fn host_id(
        &mut self,
        dialect: DatabaseDialect,
    ) -> Result<Option<(String, String)>, Error>;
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
        )
            -> Pin<Box<dyn Future<Output = Result<Box<dyn MonitoringConnection>, Error>> + Send>>
        + Send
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
    /// Weak: the container owns the monitor cache that owns this monitor.
    pub core_services: Weak<CoreServicesContainer>,
    pub cluster_id: String,
    pub initial_host_spec: HostSpec,
    pub instance_template: HostSpec,
    pub props: Properties,
    pub refresh_rate_ns: u64,
    pub high_refresh_rate_ns: u64,
    pub dialect: DatabaseDialect,
    pub connect_fn: MonitoringConnectFn,
    /// Overrides how the monitor and its node workers read topology.
    ///
    /// Supplied by host list providers whose topology is not the standard single-region
    /// Aurora shape — an Aurora Global Database, for instance, reads a four-column
    /// cross-region view and needs a DNS template per region. `None` builds
    /// [`AuroraTopologyUtils`] from the dialect's `TopologyInfo`.
    pub topology_utils: Option<Arc<dyn TopologyUtils>>,
    /// Regions the application can reach, lowercased. `None` places no restriction.
    ///
    /// Only meaningful for a cluster whose topology spans regions — an Aurora Global
    /// Database. The monitor will not open connections to hosts outside this set.
    pub accessible_regions: Option<Arc<HashSet<String>>>,
}

pub struct ClusterTopologyMonitorImpl {
    core_services: Weak<CoreServicesContainer>,
    cluster_id: String,
    initial_host_spec: HostSpec,
    instance_template: HostSpec,
    _props: Properties,
    monitoring_props: Properties,
    refresh_rate_ns: u64,
    high_refresh_rate_ns: u64,
    dialect: DatabaseDialect,
    connect_fn: MonitoringConnectFn,
    topology_utils: Option<Arc<dyn TopologyUtils>>,
    accessible_regions: Option<Arc<HashSet<String>>>,

    stopped: Arc<AtomicBool>,
    last_activity: Arc<Mutex<Instant>>,

    request_to_update: Arc<AtomicBool>,
    wake_notify: Arc<Notify>,
    topology_watch_tx: Arc<watch::Sender<u64>>,
    topology_watch_rx: watch::Receiver<u64>,

    task_handle: Mutex<Option<JoinHandle<()>>>,

    shared: Arc<MonitorSharedState>,
}

impl ClusterTopologyMonitorImpl {
    pub fn new(config: ClusterTopologyMonitorConfig) -> Self {
        let monitoring_props = build_monitoring_properties(&config.props);
        let (watch_tx, watch_rx) = watch::channel(0u64);

        Self {
            core_services: config.core_services,
            cluster_id: config.cluster_id,
            initial_host_spec: config.initial_host_spec,
            instance_template: config.instance_template,
            _props: config.props,
            monitoring_props,
            refresh_rate_ns: config.refresh_rate_ns,
            high_refresh_rate_ns: config.high_refresh_rate_ns,
            dialect: config.dialect,
            connect_fn: config.connect_fn,
            topology_utils: config.topology_utils,
            accessible_regions: config.accessible_regions,
            stopped: Arc::new(AtomicBool::new(false)),
            last_activity: Arc::new(Mutex::new(Instant::now())),
            request_to_update: Arc::new(AtomicBool::new(false)),
            wake_notify: Arc::new(Notify::new()),
            topology_watch_tx: Arc::new(watch_tx),
            topology_watch_rx: watch_rx,
            task_handle: Mutex::new(None),
            shared: Arc::new(MonitorSharedState::new()),
        }
    }

    // ─── Topology cache operations ──────────────────────────────────────────

    fn get_stored_hosts(&self) -> Option<Vec<HostSpec>> {
        let core = self.core_services.upgrade()?;
        core.storage_service
            .get_cluster_topology(&self.cluster_id, false)
            .map(|t| t.hosts)
    }

    fn clear_topology_cache(&self) {
        if let Some(core) = self.core_services.upgrade() {
            core.storage_service
                .remove_cluster_topology(&self.cluster_id);
        }
        self.request_to_update.store(false, Ordering::SeqCst);
        self.topology_watch_tx.send_modify(|g| *g += 1);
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
            core_services: Weak::clone(&self.core_services),
            cluster_id: self.cluster_id.clone(),
            initial_host_spec: self.initial_host_spec.clone(),
            instance_template: self.instance_template.clone(),
            props: self.monitoring_props.clone(),
            refresh_rate_ns: self.refresh_rate_ns,
            high_refresh_rate_ns: self.high_refresh_rate_ns,
            dialect: self.dialect,
            connect_fn: self.connect_fn.clone(),
            topology_utils: self.topology_utils.clone(),
            accessible_regions: self.accessible_regions.clone(),
            stopped: Arc::clone(&self.stopped),
            last_activity: Arc::clone(&self.last_activity),
            request_to_update: Arc::clone(&self.request_to_update),
            wake_notify: Arc::clone(&self.wake_notify),
            topology_watch_tx: Arc::clone(&self.topology_watch_tx),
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
            let label = monitor_label(self.dialect);
            log::debug!(
                "[{label}] received reset event for cluster '{}'",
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
    ) -> Result<Option<Vec<HostSpec>>, Error> {
        if let Some(ref msg) = *self.shared.fatal_error.lock() {
            return Err(Error::configuration(msg.clone()));
        }

        // Sample the generation before signalling the monitor, so a refresh that
        // completes before the wait starts is not absorbed into the baseline.
        let mut rx = self.topology_watch_rx.clone();
        let gen_before = *rx.borrow_and_update();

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
                return Err(Error::timeout(format!(
                    "topology not updated within {}ms",
                    timeout_ms
                )));
            }

            if let Some(ref msg) = *self.shared.fatal_error.lock() {
                return Err(Error::configuration(msg.clone()));
            }

            // Check if topology was already updated before we start waiting.
            if *rx.borrow_and_update() != gen_before {
                return Ok(self.get_stored_hosts());
            }

            // Wait for the watch value to change. Unlike Notify, watch::changed()
            // never misses updates — it returns immediately if the value changed
            // since the last borrow_and_update/changed call.
            match tokio::time::timeout(remaining, rx.changed()).await {
                Ok(Ok(())) => {
                    // An unrecoverable error also bumps the generation in order to wake
                    // this wait, so re-check it before treating the wake as a topology
                    // update and reporting success.
                    if let Some(ref msg) = *self.shared.fatal_error.lock() {
                        return Err(Error::configuration(msg.clone()));
                    }
                    if *rx.borrow_and_update() != gen_before {
                        return Ok(self.get_stored_hosts());
                    }
                }
                Ok(Err(_)) => {
                    // Sender dropped — monitor stopped
                    return Ok(self.get_stored_hosts());
                }
                Err(_) => {
                    return Err(Error::timeout(format!(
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
    core_services: Weak<CoreServicesContainer>,
    cluster_id: String,
    initial_host_spec: HostSpec,
    instance_template: HostSpec,
    props: Properties,
    refresh_rate_ns: u64,
    high_refresh_rate_ns: u64,
    dialect: DatabaseDialect,
    connect_fn: MonitoringConnectFn,
    topology_utils: Option<Arc<dyn TopologyUtils>>,
    accessible_regions: Option<Arc<HashSet<String>>>,
    stopped: Arc<AtomicBool>,
    last_activity: Arc<Mutex<Instant>>,
    request_to_update: Arc<AtomicBool>,
    wake_notify: Arc<Notify>,
    topology_watch_tx: Arc<watch::Sender<u64>>,
    shared: Arc<MonitorSharedState>,
}

// ─── Topology refresh context ─────────────────────────────────────────────────

struct TopologyRefreshContext<'a> {
    topology_utils: &'a dyn TopologyUtils,
    initial_host_spec: &'a HostSpec,
    instance_template: &'a HostSpec,
    core_services: &'a CoreServicesContainer,
    cluster_id: &'a str,
    dialect: DatabaseDialect,
    request_to_update: &'a AtomicBool,
    topology_watch_tx: &'a watch::Sender<u64>,
}

// ─── Monitor loop ─────────────────────────────────────────────────────────────

async fn monitor_loop(ctx: MonitorLoopContext) {
    let label = monitor_label(ctx.dialect);

    // A provider may override how topology is read; otherwise it is the dialect's
    // single-region Aurora topology.
    let topology_utils: Arc<dyn TopologyUtils> = match ctx.topology_utils.as_ref() {
        Some(utils) => Arc::clone(utils),
        // A global dialect's topology lives in a view the single-region utils cannot read,
        // and the utils are the provider's to supply. Reaching here means a provider was
        // built with a global dialect but never had `set_topology_utils` called, so
        // reading topology anyway would misparse the cross-region view.
        None if ctx.dialect.spans_regions() => {
            log::error!(
                "[{label}] cluster '{}' resolved to a global dialect but the \
                 monitor has no cross-region topology utils; stopping rather than reading \
                 the cross-region view with the single-region parser",
                ctx.cluster_id
            );
            return;
        }
        None => match ctx.dialect.topology_info() {
            Some(info) => Arc::new(AuroraTopologyUtils::new(info, ctx.dialect.dialect_type())),
            None => {
                log::error!(
                    "[{label}] no topology info available for cluster '{}'; \
                     monitor cannot operate without topology queries, stopping",
                    ctx.cluster_id
                );
                return;
            }
        },
    };

    let mut monitoring_conn: Option<Box<dyn MonitoringConnection>> = None;
    let mut submitted_nodes: HashSet<String> = HashSet::new();
    let mut node_handles: Vec<JoinHandle<()>> = Vec::new();
    let mut upgrade_handle: Option<JoinHandle<Result<Box<dyn MonitoringConnection>, Error>>> = None;

    // Logged at info because it is the one line that says which topology shape this
    // monitor reads, and the settings that shape depends on.
    log::info!(
        "[{label}] starting monitor loop for cluster '{}' (initial host: {}, dialect: {}, \
         accessible regions: {:?}, stable topology window: {}s)",
        ctx.cluster_id,
        ctx.initial_host_spec.host,
        ctx.dialect.code(),
        ctx.accessible_regions.as_deref(),
        stable_topologies_duration_ns(ctx.dialect) / 1_000_000_000
    );

    while !ctx.stopped.load(Ordering::SeqCst) {
        *ctx.last_activity.lock() = Instant::now();

        // The container owns the monitor cache that owns this monitor, so the loop holds
        // it weakly and takes a strong handle only for the length of one iteration. Once
        // the container is gone there is nothing left to publish to.
        let Some(core) = ctx.core_services.upgrade() else {
            log::debug!(
                "[{label}] core services dropped, stopping monitor for cluster '{}'",
                ctx.cluster_id
            );
            break;
        };
        let topo_ctx = TopologyRefreshContext {
            topology_utils: topology_utils.as_ref(),
            initial_host_spec: &ctx.initial_host_spec,
            instance_template: &ctx.instance_template,
            core_services: &core,
            cluster_id: &ctx.cluster_id,
            dialect: ctx.dialect,
            request_to_update: &ctx.request_to_update,
            topology_watch_tx: &ctx.topology_watch_tx,
        };

        // Check if a reset was requested (e.g., from a MonitorResetEvent).
        // When set, stop all in-flight node workers and clear local state so
        // the next iteration starts fresh. We await termination of all node
        // threads to ensure connections are handed off before spawning new ones.
        if ctx.shared.reset_requested.swap(false, Ordering::SeqCst) {
            log::debug!(
                "[{label}] processing reset for cluster '{}'",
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
                log::debug!("[{label}] entering panic mode, spawning node workers");

                ctx.shared.node_threads_stop.store(false, Ordering::SeqCst);
                *ctx.shared.node_threads_writer.lock() = None;
                *ctx.shared.node_threads_latest_topology.lock() = None;

                let mut hosts = get_stored_hosts_static(&core, &ctx.cluster_id);

                if hosts.is_none() {
                    // No cached topology. Try connecting to initial host.
                    if let Some((conn, fetched_hosts)) = open_any_connection_and_update_topology(
                        &ctx.connect_fn,
                        &ctx.props,
                        &topo_ctx,
                        &ctx.shared,
                        ctx.accessible_regions.as_deref(),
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

                let are_hosts_from_topology = hosts.is_some();
                let hosts = hosts.unwrap_or_else(|| vec![ctx.initial_host_spec.clone()]);

                // Signal existing workers to stop and await them so they can
                // hand off their connections before we spawn new workers.
                ctx.shared.node_threads_stop.store(true, Ordering::SeqCst);
                for handle in node_handles.drain(..) {
                    let _ = handle.await;
                }
                ctx.shared.node_threads_stop.store(false, Ordering::SeqCst);

                let (monitored_hosts, some_regions_inaccessible) = hosts_to_monitor(
                    &hosts,
                    are_hosts_from_topology,
                    ctx.accessible_regions.as_deref(),
                );

                let baseline_writer = ctx.shared.last_known_writer.lock().clone();
                for host in monitored_hosts {
                    if submitted_nodes.contains(&host.host) {
                        continue;
                    }

                    let worker = NodeMonitoringWorker {
                        host_spec: host.clone(),
                        baseline_writer: baseline_writer.clone(),
                        some_regions_inaccessible,
                        props: ctx.props.clone(),
                        initial_host_spec: ctx.initial_host_spec.clone(),
                        instance_template: ctx.instance_template.clone(),
                        dialect: ctx.dialect,
                        connect_fn: ctx.connect_fn.clone(),
                        shared: Arc::clone(&ctx.shared),
                        topology_utils: Arc::clone(&topology_utils),
                        core_services: Weak::clone(&ctx.core_services),
                        cluster_id: ctx.cluster_id.clone(),
                        topology_watch_tx: Arc::clone(&ctx.topology_watch_tx),
                        request_to_update: Arc::clone(&ctx.request_to_update),
                    };

                    let handle = tokio::spawn(worker.run());
                    node_handles.push(handle);
                    submitted_nodes.insert(host.host.clone());
                }
            } else {
                let writer_found = ctx.shared.node_threads_writer.lock().take();
                if let Some(writer_host) = writer_found {
                    log::debug!(
                        "[{label}] writer found by node worker: {}",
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
                    let (monitored_hosts, some_regions_inaccessible) =
                        hosts_to_monitor(&hosts, true, ctx.accessible_regions.as_deref());

                    let baseline_writer = ctx.shared.last_known_writer.lock().clone();
                    for host in monitored_hosts {
                        if submitted_nodes.contains(&host.host) {
                            continue;
                        }

                        let worker = NodeMonitoringWorker {
                            host_spec: host.clone(),
                            baseline_writer: baseline_writer.clone(),
                            some_regions_inaccessible,
                            props: ctx.props.clone(),
                            initial_host_spec: ctx.initial_host_spec.clone(),
                            instance_template: ctx.instance_template.clone(),
                            dialect: ctx.dialect,
                            connect_fn: ctx.connect_fn.clone(),
                            shared: Arc::clone(&ctx.shared),
                            topology_utils: Arc::clone(&topology_utils),
                            core_services: Weak::clone(&ctx.core_services),
                            cluster_id: ctx.cluster_id.clone(),
                            topology_watch_tx: Arc::clone(&ctx.topology_watch_tx),
                            request_to_update: Arc::clone(&ctx.request_to_update),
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
                log::debug!("[{label}] dropping monitoring connection for writer verification");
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
                            // A writer outside the accessible regions cannot be connected
                            // to, so retrying the upgrade every refresh would only burn a
                            // connect timeout per cycle.
                            let should_upgrade = rds_utils::is_region_accessible(
                                &writer.host,
                                ctx.accessible_regions.as_deref(),
                            ) && current_writer_host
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
                                log::debug!("[{label}] upgraded monitoring connection to writer");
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
                    log::debug!("[{label}] monitoring connection lost, entering panic mode");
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
        "[{label}] monitor loop stopped for cluster '{}'",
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

/// Store `hosts` as the cluster's topology and wake every caller waiting for a refresh.
fn update_topology_cache_static(
    core_services: &CoreServicesContainer,
    cluster_id: &str,
    hosts: &[HostSpec],
    request_to_update: &AtomicBool,
    topology_watch_tx: &watch::Sender<u64>,
) {
    core_services.storage_service.set_cluster_topology(
        cluster_id.to_string(),
        ClusterTopology {
            hosts: hosts.to_vec(),
        },
        TOPOLOGY_CACHE_TTL,
    );
    request_to_update.store(false, Ordering::SeqCst);
    topology_watch_tx.send_modify(|g| *g += 1);
}

/// Attempt to open a connection to the initial host and fetch topology.
///
/// Returns the connection, whatever the role of the host it reached, for use as the
/// monitoring connection, together with the topology it read. Writer state is set only
/// when the connection itself verifies as the writer. Returns `None` when the host
/// cannot be reached, so the caller falls through to node-worker-based discovery.
async fn open_any_connection_and_update_topology(
    connect_fn: &MonitoringConnectFn,
    props: &Properties,
    topo_ctx: &TopologyRefreshContext<'_>,
    shared: &MonitorSharedState,
    accessible_regions: Option<&HashSet<String>>,
) -> Option<(Box<dyn MonitoringConnection>, Option<Vec<HostSpec>>)> {
    let label = monitor_label(topo_ctx.dialect);

    // Topology is discovered through this host, so a host the application cannot reach
    // leaves the monitor with no way in. Treated as fatal so callers waiting on topology
    // fail with the configuration error instead of timing out against an unreachable host.
    // Only a region that can be read and is absent from the list rejects the host: a global
    // endpoint carries no region, and it is the usual way into a global cluster.
    if rds_utils::is_region_known_inaccessible(&topo_ctx.initial_host_spec.host, accessible_regions)
    {
        shared.record_fatal_error(format!(
            "Host '{}' is in a region that 'gdb_accessible_regions' does not list. Topology \
             cannot be discovered through a host the application cannot reach.",
            topo_ctx.initial_host_spec.host
        ));
        return None;
    }

    let mut conn =
        match connect_with_timeout(connect_fn, topo_ctx.initial_host_spec.clone(), props).await {
            Ok(c) => c,
            Err(_) => return None,
        };

    log::debug!(
        "[{label}] opened connection to {}",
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
                    "[{label}] connection is writer: {}",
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
                    "[{label}] connection is writer (via cluster/custom endpoint): {}",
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
            log::debug!("[{label}] topology query returned {} hosts", hosts.len());
            // Writer state is not taken from this topology: during a failover a reader can
            // still list the old writer. Regular mode records the topology's writer as the last
            // known writer on its next refresh.

            update_topology_cache_static(
                topo_ctx.core_services,
                topo_ctx.cluster_id,
                &hosts,
                topo_ctx.request_to_update,
                topo_ctx.topology_watch_tx,
            );
            Some(hosts)
        }
        Ok(Some(_hosts)) => {
            log::debug!("[{label}] topology query returned empty hosts list");
            None
        }
        Ok(None) => {
            log::debug!("[{label}] topology query returned None (no writer found)");
            None
        }
        Err(e) => {
            log::debug!("[{label}] topology query failed: {e}");
            None
        }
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

/// Restrict a host list to the regions the application can reach.
///
/// Node workers open a connection to every host they are given, so a host outside the
/// accessible set costs a connect timeout and a backoff cycle on each entry into panic
/// mode without ever being usable. `None` places no restriction and keeps every host.
fn filter_hosts_for_node_monitoring<'a>(
    hosts: &'a [HostSpec],
    accessible_regions: Option<&HashSet<String>>,
) -> Vec<&'a HostSpec> {
    hosts
        .iter()
        .filter(|host| rds_utils::is_region_accessible(&host.host, accessible_regions))
        .collect()
}

/// The hosts a panic-mode cycle should monitor, and whether region filtering removed any.
///
/// Region filtering applies only to a host list that came from topology. Every such host
/// is built from a configured region template, so its region is readable and the filter
/// answers a question about the configured regions. The initial-host fallback is not one:
/// a global endpoint carries no region, so filtering it would leave nothing to monitor for
/// a reason that has nothing to do with which regions are reachable.
fn hosts_to_monitor<'a>(
    hosts: &'a [HostSpec],
    are_hosts_from_topology: bool,
    accessible_regions: Option<&HashSet<String>>,
) -> (Vec<&'a HostSpec>, bool) {
    if !are_hosts_from_topology {
        return (hosts.iter().collect(), false);
    }

    let monitored = filter_hosts_for_node_monitoring(hosts, accessible_regions);
    let some_regions_inaccessible = monitored.len() < hosts.len();
    (monitored, some_regions_inaccessible)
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
    let label = monitor_label(topo_ctx.dialect);

    match conn
        .query_for_topology(
            topo_ctx.topology_utils,
            topo_ctx.initial_host_spec,
            topo_ctx.instance_template,
        )
        .await
    {
        Ok(Some(hosts)) if !hosts.is_empty() => {
            update_topology_cache_static(
                topo_ctx.core_services,
                topo_ctx.cluster_id,
                &hosts,
                topo_ctx.request_to_update,
                topo_ctx.topology_watch_tx,
            );
            Some(hosts)
        }
        Ok(_) => {
            // Empty or None topology result — treat as a successful query that
            // returned no useful data. The connection is still alive so return
            // Some to avoid triggering panic mode, but do NOT increment
            // topology_watch_tx — no actual topology update
            // occurred and force_refresh callers should not unblock with stale data.
            Some(Vec::new())
        }
        Err(e) => {
            if !is_network_error(topo_ctx.dialect, &e) {
                log::warn!("[{label}] non-network error fetching topology: {}", e);
            }
            None
        }
    }
}

/// The fields that decide whether two reader-reported topologies describe the same
/// cluster, ordered by host so the comparison does not depend on row order.
///
/// The topology query does not order its rows, so two readers routinely report the same
/// cluster in different sequences. Comparing by position would read that as disagreement
/// and no reader set larger than one would ever be accepted.
fn comparable_reader_topology(hosts: &[HostSpec]) -> Vec<(&str, u16, HostRole, HostAvailability)> {
    let mut fields: Vec<_> = hosts
        .iter()
        .map(|h| (h.host.as_str(), h.port, h.role, h.availability()))
        .collect();
    fields.sort_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)));
    fields
}

fn check_stable_reader_topologies(
    ctx: &MonitorLoopContext,
    submitted_nodes: &HashSet<String>,
) -> bool {
    let Some(core_services) = ctx.core_services.upgrade() else {
        return false;
    };
    let cluster_id = &ctx.cluster_id;
    let shared = &ctx.shared;

    let label = monitor_label(ctx.dialect);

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

    let reference = comparable_reader_topology(topologies[0]);
    let all_match = topologies
        .iter()
        .skip(1)
        .all(|t| comparable_reader_topology(t) == reference);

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

    if nanos_since_start() > start + stable_topologies_duration_ns(ctx.dialect) {
        shared.stable_topologies_start_ns.store(0, Ordering::SeqCst);

        if let Some(hosts) = stable_hosts {
            log::debug!(
                "[{label}] stable reader topology detected ({} hosts), publishing",
                hosts.len()
            );

            return publish_stable_reader_topology(ctx, &hosts);
        }
    }

    false
}

/// Stores the agreed topology and wakes anything waiting on a refresh, then reports
/// whether a connection exists to leave panic mode with.
///
/// Storing is unconditional: a blocked refresh only needs the host list, and a worker
/// hands off its connection once it stops, having withdrawn its topology first.
fn publish_stable_reader_topology(ctx: &MonitorLoopContext, hosts: &[HostSpec]) -> bool {
    let Some(core_services) = ctx.core_services.upgrade() else {
        return false;
    };
    let demoted = demote_unconfirmed_writer(ctx, hosts);
    let hosts = demoted.as_deref().unwrap_or(hosts);

    update_hosts_availability(hosts, &ctx.shared);

    update_topology_cache_static(
        &core_services,
        &ctx.cluster_id,
        hosts,
        &ctx.request_to_update,
        &ctx.topology_watch_tx,
    );

    !ctx.shared.node_threads_connections.lock().is_empty()
}

/// Clears a writer role no probe confirmed, or `None` to publish `hosts` unchanged.
///
/// Only nodes inside the accessible regions are ever monitored, so a writer none of
/// them confirmed is evidence of nothing: the writer may have moved to a region this
/// application cannot reach, where no refresh will ever find it. Publishing the role
/// anyway sends a writer-only failover to spend its whole budget on that host.
fn demote_unconfirmed_writer(
    ctx: &MonitorLoopContext,
    hosts: &[HostSpec],
) -> Option<Vec<HostSpec>> {
    if ctx.accessible_regions.is_none() || ctx.shared.writer_host_spec.lock().is_some() {
        return None;
    }

    let label = monitor_label(ctx.dialect);
    let mut found = false;
    let demoted: Vec<HostSpec> = hosts
        .iter()
        .map(|host| {
            if host.role != HostRole::Writer {
                return host.clone();
            }
            found = true;
            log::debug!(
                "[{label}] no reachable node confirmed {} as the writer; publishing it as a reader",
                host.host
            );
            let mut host = host.clone();
            host.role = HostRole::Reader;
            host
        })
        .collect();

    found.then_some(demoted)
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
    topology_utils: Arc<dyn TopologyUtils>,
    core_services: Weak<CoreServicesContainer>,
    cluster_id: String,
    topology_watch_tx: Arc<watch::Sender<u64>>,
    request_to_update: Arc<AtomicBool>,
}

impl NodeMonitoringWorker {
    async fn run(self) {
        let label = worker_label(self.dialect);
        let mut connection_attempts: u32 = 0;
        let mut writer_changed = false;
        let mut conn: Option<Box<dyn MonitoringConnection>> = None;

        let utils: &dyn TopologyUtils = self.topology_utils.as_ref();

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
                        if is_unresolvable_due_to_misconfiguration(
                            &self.instance_template,
                            &self.initial_host_spec,
                            &e,
                        ) {
                            // A global cluster takes its instance patterns from a different
                            // property, so naming the regional one would send the reader to
                            // a knob that has no effect on their deployment.
                            let pattern_property = if self.dialect.spans_regions() {
                                property_definition::GLOBAL_CLUSTER_INSTANCE_HOST_PATTERNS.name
                            } else {
                                property_definition::CLUSTER_INSTANCE_HOST_PATTERN.name
                            };
                            self.shared.record_fatal_error(format!(
                                "Cannot resolve instance host for '{}'. \
                                 Set '{pattern_property}' to a pattern containing '?'.",
                                self.initial_host_spec.host
                            ));
                            self.topology_watch_tx.send_modify(|g| *g += 1);
                            break;
                        }

                        // Network is checked first: a host rejecting connections during
                        // a failover reports an error that is also a login error.
                        if is_network_error(self.dialect, &e) {
                            tokio::time::sleep(Duration::from_millis(NODE_WORKER_POLL_MS)).await;
                        } else if is_login_error(self.dialect, &e) {
                            log::warn!(
                                "[{label}] login error connecting to {}, exiting",
                                self.host_spec.host
                            );
                            break;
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

            let c = conn.as_mut().unwrap();

            let is_writer = match c.is_writer_instance(utils).await {
                Ok(is_w) => is_w,
                Err(e) => {
                    // A syntax error means the writer query itself is wrong for this
                    // database, so every retry would fail the same way.
                    if is_syntax_error(&e) {
                        log::warn!(
                            "[{label}] invalid writer query for {}: {}",
                            self.host_spec.host,
                            e
                        );
                        conn = None;
                        break;
                    }
                    // Anything else may clear up (e.g. the instance is restarting), so
                    // drop the connection and reconnect after the usual poll delay.
                    conn = None;
                    self.shared
                        .completed_one_cycle
                        .lock()
                        .insert(self.host_spec.host_id.clone());
                    self.shared
                        .reader_topologies_by_id
                        .lock()
                        .remove(&self.host_spec.host_id);
                    tokio::time::sleep(Duration::from_millis(NODE_WORKER_POLL_MS)).await;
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
                        log::debug!("[{label}] detected writer: {}", self.host_spec.host);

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
        let label = worker_label(self.dialect);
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
        // The monitor loop stops its workers once the container is gone; until then a
        // worker that finds it gone has nowhere to publish the topology.
        let Some(core_services) = self.core_services.upgrade() else {
            return;
        };

        *self.shared.node_threads_latest_topology.lock() = Some(hosts.clone());
        self.shared
            .reader_topologies_by_id
            .lock()
            .insert(self.host_spec.host_id.clone(), hosts.clone());

        if *writer_changed {
            update_hosts_availability(&hosts, &self.shared);

            update_topology_cache_static(
                &core_services,
                &self.cluster_id,
                &hosts,
                &self.request_to_update,
                &self.topology_watch_tx,
            );
            return;
        }

        let latest_writer = hosts.iter().find(|h| h.role == HostRole::Writer);
        if let (Some(latest), Some(baseline)) = (latest_writer, &self.baseline_writer)
            && (latest.host != baseline.host || latest.port != baseline.port)
        {
            *writer_changed = true;
            log::debug!(
                "[{label}] reader detected writer change: {} -> {}",
                baseline.host,
                latest.host
            );

            // Update host availability based on which nodes have reported topology.
            update_hosts_availability(&hosts, &self.shared);

            // Update the topology cache so waiting callers see the change immediately.
            update_topology_cache_static(
                &core_services,
                &self.cluster_id,
                &hosts,
                &self.request_to_update,
                &self.topology_watch_tx,
            );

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

/// Log tag for a monitor, distinguishing a cross-region monitor from a single-region one.
///
/// Both run as the same type under the same registry key, so the tag is the only thing in
/// a log line that says which topology shape is being read.
fn monitor_label(dialect: DatabaseDialect) -> &'static str {
    if dialect.spans_regions() {
        "GlobalClusterTopologyMonitor"
    } else {
        "ClusterTopologyMonitor"
    }
}

/// Log tag for a node monitoring worker, distinguished from the monitor loop's own tag so
/// a line's source stays identifiable alongside the topology shape.
fn worker_label(dialect: DatabaseDialect) -> &'static str {
    if dialect.spans_regions() {
        "GlobalNodeMonitoringWorker"
    } else {
        "NodeMonitoringWorker"
    }
}

/// How long reader-reported topologies must agree before one is accepted without a writer
/// ever being seen.
///
/// Derived from the dialect rather than configured, so the window and the topology shape
/// it applies to cannot disagree.
fn stable_topologies_duration_ns(dialect: DatabaseDialect) -> u64 {
    if dialect.spans_regions() {
        GLOBAL_STABLE_TOPOLOGIES_DURATION_NS
    } else {
        STABLE_TOPOLOGIES_DURATION_NS
    }
}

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

/// SQL state class for syntax errors and access rule violations (e.g.
/// PostgreSQL "42601" syntax error, "42P01" undefined table, MySQL "42000").
const SYNTAX_ERROR_CLASS: &str = "42";

/// Whether the error is a syntax error or access rule violation, which a retry
/// cannot fix.
fn is_syntax_error(error: &Error) -> bool {
    error
        .error_info()
        .sql_state
        .as_deref()
        .is_some_and(|sql_state| sql_state.starts_with(SYNTAX_ERROR_CLASS))
}

/// Whether a monitoring error is a network error, even if it is also a login
/// error. An error without a SQL state (e.g. an I/O failure) counts as network.
fn is_network_error(dialect: DatabaseDialect, error: &Error) -> bool {
    let info = error.error_info();
    info.sql_state.as_deref().is_none_or(|sql_state| {
        crate::error_manager::is_network_error(dialect, sql_state, info.error_code)
    })
}

/// Whether a monitoring error is a login error. An error without a SQL state is not.
fn is_login_error(dialect: DatabaseDialect, error: &Error) -> bool {
    let info = error.error_info();
    info.sql_state.as_deref().is_some_and(|sql_state| {
        crate::error_manager::is_login_error(dialect, sql_state, info.error_code)
    })
}

/// Returns true if the error is a DNS failure caused by a missing instance host pattern
/// (instance template is bare "?" and the initial host is not a recognized RDS endpoint).
fn is_unresolvable_due_to_misconfiguration(
    instance_template: &HostSpec,
    initial_host_spec: &HostSpec,
    error: &Error,
) -> bool {
    if !rds_utils::is_bare_instance_pattern(&instance_template.host) {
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
) -> Result<Box<dyn MonitoringConnection>, Error> {
    let timeout_ms = props
        .get("connect_timeout")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(5000);

    match tokio::time::timeout(
        Duration::from_millis(timeout_ms),
        (connect_fn)(host_spec, props.clone()),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => Err(Error::timeout("monitoring connection timed out")),
    }
}

/// Builds monitoring-specific properties by stripping `topology_monitoring_` prefixed
/// overrides and applying default 5s connect and socket timeouts.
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

    if monitoring_props.get(CONNECT_TIMEOUT.name).is_none() {
        monitoring_props.set(CONNECT_TIMEOUT.name, DEFAULT_MONITORING_CONNECT_TIMEOUT_MS);
    }
    if monitoring_props.get(SOCKET_TIMEOUT.name).is_none() {
        monitoring_props.set(SOCKET_TIMEOUT.name, DEFAULT_MONITORING_SOCKET_TIMEOUT_MS);
    }

    monitoring_props
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database_dialect::aurora_pg_dialect::AuroraPgDialect;
    use crate::database_dialect::dialect::DatabaseDialectType;
    use crate::events::monitor_reset_event::MonitorResetEvent;
    use crate::host_info::HostRole;
    use crate::monitoring::monitor::MonitorState;
    use rstest::rstest;
    use std::collections::HashSet;
    use std::sync::atomic::AtomicU64;

    // ─── Test helpers ───────────────────────────────────────────────────────────

    fn test_dialect() -> DatabaseDialect {
        DatabaseDialect::AuroraPg(AuroraPgDialect)
    }

    fn unique_cluster_id() -> String {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        format!(
            "ctm-test-cluster-{}",
            COUNTER.fetch_add(1, Ordering::Relaxed)
        )
    }

    fn test_host_spec() -> HostSpec {
        HostSpec::new(
            "instance-1".into(),
            "instance-1.cluster-xyz.us-east-1.rds.amazonaws.com".into(),
            5432,
            HostRole::Writer,
            0,
        )
    }

    fn test_instance_template() -> HostSpec {
        HostSpec::new(
            "?".into(),
            "?.cluster-xyz.us-east-1.rds.amazonaws.com".into(),
            5432,
            HostRole::Writer,
            0,
        )
    }

    fn test_props() -> Properties {
        let mut props = Properties::new();
        props.set("host", "instance-1.cluster-xyz.us-east-1.rds.amazonaws.com");
        props.set("port", "5432");
        props
    }

    /// A connect_fn that always fails (no real connections in unit tests).
    fn failing_connect_fn() -> MonitoringConnectFn {
        Arc::new(|_host, _props| {
            Box::pin(async { Err(Error::timeout("test: connection refused")) })
        })
    }

    fn store_topology(monitor: &ClusterTopologyMonitorImpl, hosts: &[HostSpec]) {
        update_topology_cache_static(
            &monitor.core_services.upgrade().unwrap(),
            &monitor.cluster_id,
            hosts,
            &monitor.request_to_update,
            &monitor.topology_watch_tx,
        );
    }

    /// The monitors hold the container weakly, so the tests keep one alive for the whole run.
    /// Every monitor uses its own cluster ID, so sharing it does not couple the tests.
    fn test_core_services() -> Arc<CoreServicesContainer> {
        static CORE: std::sync::OnceLock<Arc<CoreServicesContainer>> = std::sync::OnceLock::new();
        Arc::clone(CORE.get_or_init(|| Arc::new(CoreServicesContainer::new())))
    }

    fn make_monitor() -> ClusterTopologyMonitorImpl {
        ClusterTopologyMonitorImpl::new(ClusterTopologyMonitorConfig {
            core_services: Arc::downgrade(&test_core_services()),
            cluster_id: unique_cluster_id(),
            initial_host_spec: test_host_spec(),
            instance_template: test_instance_template(),
            props: test_props(),
            refresh_rate_ns: 30_000_000_000,
            high_refresh_rate_ns: 5_000_000_000,
            dialect: test_dialect(),
            connect_fn: failing_connect_fn(),
            topology_utils: None,
            accessible_regions: None,
        })
    }

    fn make_restricted_monitor() -> ClusterTopologyMonitorImpl {
        ClusterTopologyMonitorImpl::new(ClusterTopologyMonitorConfig {
            core_services: Arc::downgrade(&test_core_services()),
            cluster_id: unique_cluster_id(),
            initial_host_spec: test_host_spec(),
            instance_template: test_instance_template(),
            props: test_props(),
            refresh_rate_ns: 30_000_000_000,
            high_refresh_rate_ns: 5_000_000_000,
            dialect: test_dialect(),
            connect_fn: failing_connect_fn(),
            topology_utils: None,
            accessible_regions: Some(Arc::new(regions("us-east-1"))),
        })
    }

    // ─── open_any_connection_and_update_topology tests ──────────────────────────

    /// A connection to a reader: it fails the writer check and returns the topology the
    /// reader currently sees.
    struct ReaderConnection {
        topology: Vec<HostSpec>,
    }

    #[async_trait]
    impl MonitoringConnection for ReaderConnection {
        async fn query_for_topology(
            &mut self,
            _topology_utils: &dyn TopologyUtils,
            _initial_host_spec: &HostSpec,
            _instance_template: &HostSpec,
        ) -> Result<Option<Vec<HostSpec>>, Error> {
            Ok(Some(self.topology.clone()))
        }

        async fn is_writer_instance(
            &mut self,
            _topology_utils: &dyn TopologyUtils,
        ) -> Result<bool, Error> {
            Ok(false)
        }

        async fn host_role(&mut self, _dialect: DatabaseDialect) -> Result<HostRole, Error> {
            Ok(HostRole::Reader)
        }

        async fn host_id(
            &mut self,
            _dialect: DatabaseDialect,
        ) -> Result<Option<(String, String)>, Error> {
            Ok(None)
        }
    }

    // ─── NodeMonitoringWorker: writer check errors ──────────────────────────────

    /// A connection whose writer check always fails with the given SQL state.
    struct FailingWriterCheck {
        sql_state: Option<&'static str>,
    }

    #[async_trait]
    impl MonitoringConnection for FailingWriterCheck {
        async fn query_for_topology(
            &mut self,
            _topology_utils: &dyn TopologyUtils,
            _initial_host_spec: &HostSpec,
            _instance_template: &HostSpec,
        ) -> Result<Option<Vec<HostSpec>>, Error> {
            unimplemented!("the writer check fails before any topology query")
        }

        async fn is_writer_instance(
            &mut self,
            _topology_utils: &dyn TopologyUtils,
        ) -> Result<bool, Error> {
            Err(Error::driver_with_info(
                std::io::Error::other("simulated writer check failure"),
                crate::errors::ErrorInfo {
                    sql_state: self.sql_state.map(str::to_string),
                    error_code: None,
                },
            ))
        }

        async fn host_role(&mut self, _dialect: DatabaseDialect) -> Result<HostRole, Error> {
            unimplemented!("the writer check fails before the role check")
        }

        async fn host_id(
            &mut self,
            _dialect: DatabaseDialect,
        ) -> Result<Option<(String, String)>, Error> {
            unimplemented!("not used by the node worker")
        }
    }

    /// Only a syntax error stops the worker after one attempt. Every other writer
    /// check failure drops the connection and reconnects; the test stops the
    /// worker on the third connect.
    #[rstest]
    #[case::syntax_error(Some("42601"), 1)]
    #[case::undefined_table(Some("42P01"), 1)]
    #[case::invalid_password(Some("28P01"), 3)]
    #[case::access_denied(Some("28000"), 3)]
    #[case::unclassified(Some("22012"), 3)]
    #[case::network(Some("08006"), 3)]
    #[case::no_sql_state(None, 3)]
    #[tokio::test(start_paused = true)]
    async fn node_worker_stops_on_a_writer_check_error_only_for_a_syntax_error(
        #[case] sql_state: Option<&'static str>,
        #[case] expected_connects: usize,
    ) {
        const STOP_AFTER_CONNECTS: usize = 3;

        let shared = Arc::new(MonitorSharedState::new());
        let connects = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let connect_fn: MonitoringConnectFn = {
            let shared = Arc::clone(&shared);
            let connects = Arc::clone(&connects);
            Arc::new(move |_host, _props| {
                if connects.fetch_add(1, Ordering::SeqCst) + 1 >= STOP_AFTER_CONNECTS {
                    shared.node_threads_stop.store(true, Ordering::SeqCst);
                }
                Box::pin(async move {
                    Ok(Box::new(FailingWriterCheck { sql_state }) as Box<dyn MonitoringConnection>)
                })
            })
        };
        let host_spec = test_host_spec();
        let worker = NodeMonitoringWorker {
            host_spec: host_spec.clone(),
            baseline_writer: None,
            some_regions_inaccessible: false,
            props: test_props(),
            initial_host_spec: host_spec,
            instance_template: test_instance_template(),
            dialect: test_dialect(),
            connect_fn,
            shared: Arc::clone(&shared),
            topology_utils: Arc::new(AuroraTopologyUtils::new(
                test_dialect().topology_info().unwrap(),
                DatabaseDialectType::NonMultiAzCluster,
            )),
            core_services: Arc::downgrade(&test_core_services()),
            cluster_id: unique_cluster_id(),
            topology_watch_tx: Arc::new(watch::channel(0u64).0),
            request_to_update: Arc::new(AtomicBool::new(false)),
        };

        tokio::time::timeout(Duration::from_secs(60), worker.run())
            .await
            .expect("the worker stops");

        assert_eq!(connects.load(Ordering::SeqCst), expected_connects);
    }

    /// A node worker whose connects all fail with `sql_state`. The connect
    /// function stops the worker on the third attempt.
    fn worker_with_failing_connect(
        sql_state: &'static str,
        stop_after_connects: usize,
    ) -> (NodeMonitoringWorker, Arc<std::sync::atomic::AtomicUsize>) {
        let shared = Arc::new(MonitorSharedState::new());
        let connects = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let connect_fn: MonitoringConnectFn = {
            let shared = Arc::clone(&shared);
            let connects = Arc::clone(&connects);
            Arc::new(move |_host, _props| {
                if connects.fetch_add(1, Ordering::SeqCst) + 1 >= stop_after_connects {
                    shared.node_threads_stop.store(true, Ordering::SeqCst);
                }
                Box::pin(async move {
                    Err(Error::driver_with_info(
                        std::io::Error::other("simulated connect failure"),
                        crate::errors::ErrorInfo {
                            sql_state: Some(sql_state.to_string()),
                            error_code: None,
                        },
                    ))
                })
            })
        };
        let host_spec = test_host_spec();
        let worker = NodeMonitoringWorker {
            host_spec: host_spec.clone(),
            baseline_writer: None,
            some_regions_inaccessible: false,
            props: test_props(),
            initial_host_spec: host_spec,
            instance_template: test_instance_template(),
            dialect: test_dialect(),
            connect_fn,
            shared,
            topology_utils: Arc::new(AuroraTopologyUtils::new(
                test_dialect().topology_info().unwrap(),
                DatabaseDialectType::NonMultiAzCluster,
            )),
            core_services: Arc::downgrade(&test_core_services()),
            cluster_id: unique_cluster_id(),
            topology_watch_tx: Arc::new(watch::channel(0u64).0),
            request_to_update: Arc::new(AtomicBool::new(false)),
        };
        (worker, connects)
    }

    /// A login error on connect stops the worker. "08004" is also a network
    /// error on PostgreSQL (a host rejecting connections during a failover), so
    /// the worker keeps retrying it.
    #[rstest]
    #[case::invalid_password("28P01", 1)]
    #[case::connection_rejected("08004", 3)]
    #[case::network("08006", 3)]
    #[case::unclassified("22012", 3)]
    #[tokio::test(start_paused = true)]
    async fn node_worker_retries_a_connect_error_unless_it_is_only_a_login_error(
        #[case] sql_state: &'static str,
        #[case] expected_connects: usize,
    ) {
        let (worker, connects) = worker_with_failing_connect(sql_state, 3);

        tokio::time::timeout(Duration::from_secs(60), worker.run())
            .await
            .expect("the worker stops");

        assert_eq!(connects.load(Ordering::SeqCst), expected_connects);
    }

    /// During a failover a reader can still list the old writer, so a reader's topology
    /// must not set writer state. A verified writer would also suppress the move of the
    /// monitoring connection to the writer.
    #[tokio::test]
    async fn open_any_does_not_verify_a_writer_named_by_a_reader() {
        let reader_view = vec![
            HostSpec::new(
                "old-writer".into(),
                "old-writer.com".into(),
                5432,
                HostRole::Writer,
                0,
            ),
            HostSpec::new(
                "reader".into(),
                "reader.com".into(),
                5432,
                HostRole::Reader,
                0,
            ),
        ];
        let topology = reader_view.clone();
        let connect_fn: MonitoringConnectFn = Arc::new(move |_host, _props| {
            let topology = topology.clone();
            Box::pin(async move {
                Ok(Box::new(ReaderConnection { topology }) as Box<dyn MonitoringConnection>)
            })
        });

        let core_services = CoreServicesContainer::new();
        let cluster_id = unique_cluster_id();
        let initial_host_spec = test_host_spec();
        let instance_template = test_instance_template();
        let topology_utils = AuroraTopologyUtils::new(
            test_dialect().topology_info().unwrap(),
            DatabaseDialectType::NonMultiAzCluster,
        );
        let request_to_update = AtomicBool::new(false);
        let (topology_watch_tx, _rx) = watch::channel(0u64);
        let topo_ctx = TopologyRefreshContext {
            topology_utils: &topology_utils,
            initial_host_spec: &initial_host_spec,
            instance_template: &instance_template,
            core_services: &core_services,
            cluster_id: &cluster_id,
            dialect: test_dialect(),
            request_to_update: &request_to_update,
            topology_watch_tx: &topology_watch_tx,
        };
        let shared = MonitorSharedState::new();

        let (_conn, hosts) = open_any_connection_and_update_topology(
            &connect_fn,
            &test_props(),
            &topo_ctx,
            &shared,
            None,
        )
        .await
        .expect("a reachable reader is still used as the monitoring connection");

        assert_eq!(hosts, Some(reader_view));
        assert!(shared.writer_host_spec.lock().is_none());
        assert!(shared.last_known_writer.lock().is_none());
    }

    // ─── build_monitoring_properties tests ──────────────────────────────────────

    #[rstest::rstest]
    #[case::connect("connect_timeout")]
    #[case::socket("socket_timeout")]
    fn build_monitoring_properties_adds_default_timeout(#[case] key: &str) {
        let props = Properties::new();
        let monitoring = build_monitoring_properties(&props);
        assert_eq!(monitoring.get(key), Some("5000"));
    }

    #[rstest::rstest]
    #[case::connect("connect_timeout")]
    #[case::socket("socket_timeout")]
    fn build_monitoring_properties_preserves_explicit_timeout(#[case] key: &str) {
        let mut props = Properties::new();
        props.set(key, "10000");
        let monitoring = build_monitoring_properties(&props);
        assert_eq!(monitoring.get(key), Some("10000"));
    }

    #[test]
    fn build_monitoring_properties_prefixed_socket_timeout_wins() {
        let mut props = Properties::new();
        props.set("socket_timeout", "60000");
        props.set("topology_monitoring_socket_timeout", "2000");
        let monitoring = build_monitoring_properties(&props);
        assert_eq!(monitoring.get("socket_timeout"), Some("2000"));
    }

    #[test]
    fn build_monitoring_properties_strips_prefix_and_applies_override() {
        let mut props = Properties::new();
        props.set("connect_timeout", "3000");
        props.set("topology_monitoring_connect_timeout", "8000");
        let monitoring = build_monitoring_properties(&props);
        assert_eq!(monitoring.get("connect_timeout"), Some("8000"));
        assert!(
            monitoring
                .get("topology_monitoring_connect_timeout")
                .is_none()
        );
    }

    #[test]
    fn build_monitoring_properties_applies_multiple_overrides() {
        let mut props = Properties::new();
        props.set("host", "original.host");
        props.set("topology_monitoring_host", "monitoring.host");
        props.set("topology_monitoring_port", "9999");
        let monitoring = build_monitoring_properties(&props);
        assert_eq!(monitoring.get("host"), Some("monitoring.host"));
        assert_eq!(monitoring.get("port"), Some("9999"));
        assert!(monitoring.get("topology_monitoring_host").is_none());
        assert!(monitoring.get("topology_monitoring_port").is_none());
    }

    #[test]
    fn build_monitoring_properties_preserves_non_prefixed_props() {
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("password", "secret");
        let monitoring = build_monitoring_properties(&props);
        assert_eq!(monitoring.get("user"), Some("admin"));
        assert_eq!(monitoring.get("password"), Some("secret"));
    }

    // ─── calculate_backoff_with_jitter tests ────────────────────────────────────

    #[test]
    fn backoff_first_attempt_within_bounds() {
        for _ in 0..100 {
            let backoff = calculate_backoff_with_jitter(0);
            // attempt=0 → base = 100ms * 2^0 = 100ms, jitter in [0.5, 1.0) → [50, 100)
            assert!(backoff >= 50, "backoff was {backoff}");
            assert!(backoff <= 100, "backoff was {backoff}");
        }
    }

    #[test]
    fn backoff_never_exceeds_max() {
        for attempt in 0..20 {
            for _ in 0..50 {
                let backoff = calculate_backoff_with_jitter(attempt);
                assert!(backoff <= MAX_BACKOFF_MS, "backoff was {backoff}");
            }
        }
    }

    #[test]
    fn backoff_increases_with_attempts() {
        // Median of many samples should increase.
        let samples = |attempt| {
            let mut values: Vec<u64> = (0..200)
                .map(|_| calculate_backoff_with_jitter(attempt))
                .collect();
            values.sort();
            values[100]
        };
        let median_0 = samples(0);
        let median_3 = samples(3);
        assert!(median_3 > median_0);
    }

    // ─── is_unresolvable_due_to_misconfiguration tests ──────────────────────────

    #[test]
    fn misconfiguration_detected_when_template_is_bare_placeholder() {
        let template = HostSpec::new("?".into(), "?".into(), 5432, HostRole::Writer, 0);
        let initial = HostSpec::new(
            "custom".into(),
            "my-custom-host.example.com".into(),
            5432,
            HostRole::Writer,
            0,
        );
        let error = Error::timeout("could not resolve host: DNS resolution failed");
        assert!(is_unresolvable_due_to_misconfiguration(
            &template, &initial, &error
        ));
    }

    #[test]
    fn misconfiguration_not_detected_when_template_has_real_pattern() {
        let template = HostSpec::new(
            "?".into(),
            "?.cluster-xyz.us-east-1.rds.amazonaws.com".into(),
            5432,
            HostRole::Writer,
            0,
        );
        let initial = HostSpec::new(
            "custom".into(),
            "my-custom-host.example.com".into(),
            5432,
            HostRole::Writer,
            0,
        );
        let error = Error::timeout("could not resolve host: DNS resolution failed");
        assert!(!is_unresolvable_due_to_misconfiguration(
            &template, &initial, &error
        ));
    }

    #[test]
    fn misconfiguration_not_detected_for_rds_host() {
        let template = HostSpec::new("?".into(), "?".into(), 5432, HostRole::Writer, 0);
        let initial = HostSpec::new(
            "my-instance".into(),
            "my-instance.cx422ywmsto6.us-east-2.rds.amazonaws.com".into(),
            5432,
            HostRole::Writer,
            0,
        );
        let error = Error::timeout("could not resolve host");
        assert!(!is_unresolvable_due_to_misconfiguration(
            &template, &initial, &error
        ));
    }

    #[test]
    fn misconfiguration_not_detected_for_non_dns_error() {
        let template = HostSpec::new("?".into(), "?".into(), 5432, HostRole::Writer, 0);
        let initial = HostSpec::new(
            "custom".into(),
            "my-custom-host.example.com".into(),
            5432,
            HostRole::Writer,
            0,
        );
        let error = Error::timeout("connection refused");
        assert!(!is_unresolvable_due_to_misconfiguration(
            &template, &initial, &error
        ));
    }

    // ─── MonitorSharedState tests ───────────────────────────────────────────────

    #[test]
    fn shared_state_new_has_no_writer() {
        let state = MonitorSharedState::new();
        assert!(state.writer_host_spec.lock().is_none());
        assert!(state.last_known_writer.lock().is_none());
        assert!(!state.node_threads_stop.load(Ordering::SeqCst));
    }

    #[test]
    fn shared_state_reset_clears_all_fields() {
        let state = MonitorSharedState::new();
        *state.writer_host_spec.lock() = Some(test_host_spec());
        *state.last_known_writer.lock() = Some(test_host_spec());
        state.node_threads_stop.store(false, Ordering::SeqCst);
        state
            .stable_topologies_start_ns
            .store(12345, Ordering::SeqCst);

        state.reset();

        assert!(state.writer_host_spec.lock().is_none());
        assert!(state.last_known_writer.lock().is_none());
        assert!(state.node_threads_stop.load(Ordering::SeqCst));
        assert_eq!(state.stable_topologies_start_ns.load(Ordering::SeqCst), 0);
        assert!(state.reset_requested.load(Ordering::SeqCst));
    }

    #[test]
    fn shared_state_record_fatal_error_sets_once() {
        let state = MonitorSharedState::new();
        state.record_fatal_error("first error".to_string());
        state.record_fatal_error("second error".to_string());

        let guard = state.fatal_error.lock();
        assert_eq!(guard.as_deref(), Some("first error"));
        assert!(state.node_threads_stop.load(Ordering::SeqCst));
    }

    // ─── Accessible region filtering ────────────────────────────────────────────

    fn host_in(region: &str, instance_id: &str) -> HostSpec {
        HostSpec::new(
            instance_id.into(),
            format!("{instance_id}.123456789012.{region}.rds.amazonaws.com"),
            5432,
            HostRole::Reader,
            0,
        )
    }

    fn regions(list: &str) -> HashSet<String> {
        rds_utils::parse_accessible_regions(Some(list)).unwrap()
    }

    #[test]
    fn unrestricted_monitoring_keeps_every_host() {
        let hosts = vec![host_in("us-east-1", "a"), host_in("ap-south-1", "b")];

        let monitored = filter_hosts_for_node_monitoring(&hosts, None);

        assert_eq!(monitored, hosts.iter().collect::<Vec<_>>());
    }

    #[test]
    fn monitoring_drops_hosts_outside_the_accessible_regions() {
        let hosts = vec![
            host_in("us-east-1", "a"),
            host_in("ap-south-1", "b"),
            host_in("eu-west-1", "c"),
        ];
        let accessible = regions("us-east-1,eu-west-1");

        let monitored = filter_hosts_for_node_monitoring(&hosts, Some(&accessible));

        let ids: Vec<&str> = monitored.iter().map(|h| h.host_id.as_str()).collect();
        assert_eq!(ids, vec!["a", "c"]);
    }

    /// A host whose region cannot be read from its hostname is excluded, so a custom domain
    /// needs its region to be readable before node monitoring will reach it.
    #[test]
    fn monitoring_drops_a_host_whose_region_cannot_be_read() {
        let hosts = vec![
            host_in("us-east-1", "a"),
            HostSpec::new(
                "b".into(),
                "b.custom.example.com".into(),
                5432,
                HostRole::Reader,
                0,
            ),
        ];
        let accessible = regions("us-east-1");

        let monitored = filter_hosts_for_node_monitoring(&hosts, Some(&accessible));

        assert_eq!(monitored.len(), 1);
        assert_eq!(monitored[0].host_id, "a");
    }

    /// A cross-region reader set converges more slowly — more nodes, replication lag, and
    /// cross-region query latency — so a global cluster is given longer before a reader
    /// topology it never saw a writer in is accepted.
    #[test]
    fn a_global_dialect_widens_the_stable_topology_window() {
        let global = DatabaseDialect::GlobalAuroraMysql(
            crate::database_dialect::global_aurora_mysql_dialect::GlobalAuroraMysqlDialect,
        );

        assert_eq!(
            stable_topologies_duration_ns(global),
            GLOBAL_STABLE_TOPOLOGIES_DURATION_NS
        );
    }

    #[test]
    fn a_regional_dialect_keeps_the_default_stable_topology_window() {
        assert_eq!(
            stable_topologies_duration_ns(test_dialect()),
            STABLE_TOPOLOGIES_DURATION_NS
        );
    }

    /// The monitor infers "some regions are inaccessible" from the size difference, which is
    /// what tells a reader worker its writer observation may be the only way out of panic
    /// mode.
    #[rstest]
    #[case::all_reachable("us-east-1,ap-south-1", false)]
    #[case::one_filtered_out("us-east-1", true)]
    fn some_regions_inaccessible_follows_the_size_difference(
        #[case] accessible: &str,
        #[case] expected: bool,
    ) {
        let hosts = vec![host_in("us-east-1", "a"), host_in("ap-south-1", "b")];
        let accessible = regions(accessible);

        let monitored = filter_hosts_for_node_monitoring(&hosts, Some(&accessible));

        assert_eq!(monitored.len() < hosts.len(), expected);
    }

    #[test]
    fn a_topology_host_list_is_region_filtered() {
        let hosts = vec![host_in("us-east-1", "a"), host_in("ap-south-1", "b")];
        let accessible = regions("us-east-1");

        let (monitored, some_inaccessible) = hosts_to_monitor(&hosts, true, Some(&accessible));

        let ids: Vec<&str> = monitored.iter().map(|h| h.host_id.as_str()).collect();
        assert_eq!(ids, vec!["a"]);
        assert!(some_inaccessible);
    }

    /// The fallback the monitor uses when no topology is available yet is the initial host,
    /// and for a global cluster that is the global endpoint, whose hostname carries no
    /// region. Filtering it would leave nothing to monitor and report a region
    /// misconfiguration when the real cause is that the connection attempt failed.
    #[test]
    fn the_initial_host_fallback_is_monitored_unfiltered() {
        let global_endpoint = HostSpec::new(
            "my-global-db".into(),
            "my-global-db.global-xyz.global.rds.amazonaws.com".into(),
            5432,
            HostRole::Writer,
            0,
        );
        let hosts = vec![global_endpoint];
        let accessible = regions("us-east-1");

        let (monitored, some_inaccessible) = hosts_to_monitor(&hosts, false, Some(&accessible));

        assert_eq!(monitored.len(), 1);
        assert_eq!(monitored[0].host_id, "my-global-db");
        assert!(!some_inaccessible);
    }

    #[test]
    fn an_unrestricted_monitor_keeps_every_host_either_way() {
        let hosts = vec![host_in("us-east-1", "a"), host_in("ap-south-1", "b")];

        for from_topology in [true, false] {
            let (monitored, some_inaccessible) = hosts_to_monitor(&hosts, from_topology, None);

            assert_eq!(monitored.len(), 2);
            assert!(!some_inaccessible);
        }
    }

    // ─── ClusterTopologyMonitorImpl construction tests ──────────────────────────

    #[test]
    fn monitor_new_starts_in_running_state() {
        let monitor = make_monitor();
        assert_eq!(monitor.state(), MonitorState::Running);
    }

    #[test]
    fn monitor_new_can_dispose() {
        let monitor = make_monitor();
        assert!(monitor.can_dispose());
    }

    #[test]
    fn monitor_new_has_recent_last_activity() {
        let before = Instant::now();
        let monitor = make_monitor();
        let activity = monitor.last_activity();
        assert!(activity >= before);
    }

    // ─── Monitor trait stop/close tests ─────────────────────────────────────────

    #[test]
    fn monitor_stop_transitions_to_stopped_state() {
        let monitor = make_monitor();
        assert_eq!(monitor.state(), MonitorState::Running);
        monitor.stop();
        assert_eq!(monitor.state(), MonitorState::Stopped);
    }

    #[test]
    fn monitor_close_transitions_to_stopped_state() {
        let monitor = make_monitor();
        monitor.close();
        assert_eq!(monitor.state(), MonitorState::Stopped);
    }

    #[test]
    fn monitor_start_does_nothing_after_stop() {
        let monitor = make_monitor();
        monitor.stop();
        monitor.start();
        assert_eq!(monitor.state(), MonitorState::Stopped);
    }

    // ─── process_event tests ────────────────────────────────────────────────────

    #[test]
    fn process_event_matching_cluster_triggers_reset() {
        let monitor = make_monitor();
        let cluster_id = monitor.cluster_id.clone();

        let event = EventEnvelope::MonitorReset(MonitorResetEvent::new(cluster_id, HashSet::new()));
        monitor.process_event(&event);

        assert!(monitor.shared.reset_requested.load(Ordering::SeqCst));
    }

    #[test]
    fn process_event_different_cluster_does_not_reset() {
        let monitor = make_monitor();

        let event = EventEnvelope::MonitorReset(MonitorResetEvent::new(
            "some-other-cluster",
            HashSet::new(),
        ));
        monitor.process_event(&event);

        assert!(!monitor.shared.reset_requested.load(Ordering::SeqCst));
    }

    // ─── Topology cache tests ───────────────────────────────────────────────────

    #[test]
    fn get_stored_hosts_returns_none_initially() {
        let monitor = make_monitor();
        assert!(monitor.get_stored_hosts().is_none());
    }

    #[test]
    fn update_topology_cache_static_stores_and_retrieves_hosts() {
        let monitor = make_monitor();
        let hosts = vec![
            HostSpec::new(
                "w1".into(),
                "w1.rds.amazonaws.com".into(),
                5432,
                HostRole::Writer,
                0,
            ),
            HostSpec::new(
                "r1".into(),
                "r1.rds.amazonaws.com".into(),
                5432,
                HostRole::Reader,
                0,
            ),
        ];
        store_topology(&monitor, &hosts);

        let stored = monitor.get_stored_hosts().unwrap();
        assert_eq!(stored.len(), 2);
        assert_eq!(stored[0].host_id, "w1");
        assert_eq!(stored[1].host_id, "r1");
    }

    // ─── stable reader topology tests ───────────────────────────────────────────

    fn loop_context(monitor: &ClusterTopologyMonitorImpl) -> MonitorLoopContext {
        MonitorLoopContext {
            core_services: Weak::clone(&monitor.core_services),
            cluster_id: monitor.cluster_id.clone(),
            initial_host_spec: monitor.initial_host_spec.clone(),
            instance_template: monitor.instance_template.clone(),
            props: monitor.monitoring_props.clone(),
            refresh_rate_ns: monitor.refresh_rate_ns,
            high_refresh_rate_ns: monitor.high_refresh_rate_ns,
            dialect: monitor.dialect,
            connect_fn: monitor.connect_fn.clone(),
            topology_utils: monitor.topology_utils.clone(),
            accessible_regions: monitor.accessible_regions.clone(),
            stopped: Arc::clone(&monitor.stopped),
            last_activity: Arc::clone(&monitor.last_activity),
            request_to_update: Arc::clone(&monitor.request_to_update),
            wake_notify: Arc::clone(&monitor.wake_notify),
            topology_watch_tx: Arc::clone(&monitor.topology_watch_tx),
            shared: Arc::clone(&monitor.shared),
        }
    }

    fn cluster_hosts() -> Vec<HostSpec> {
        let reader = |n: u16| {
            HostSpec::new(
                format!("i-{n}"),
                format!("i-{n}.example.com"),
                5432,
                HostRole::Reader,
                0,
            )
        };
        vec![
            reader(2),
            reader(3),
            reader(4),
            HostSpec::new(
                "i-1".into(),
                "i-1.example.com".into(),
                5432,
                HostRole::Writer,
                0,
            ),
        ]
    }

    /// A cluster of one writer and three readers, with every reader having reported a
    /// topology and completed a cycle. The caller supplies each reader's view so a test
    /// can vary only the thing it is about.
    fn stable_reader_fixture(
        monitor: &ClusterTopologyMonitorImpl,
        reported: &[(&str, Vec<HostSpec>)],
    ) -> HashSet<String> {
        let hosts = cluster_hosts();
        store_topology(monitor, &hosts);

        let mut completed = monitor.shared.completed_one_cycle.lock();
        let mut reader_topologies = monitor.shared.reader_topologies_by_id.lock();
        for host in &hosts {
            completed.insert(host.host_id.clone());
        }
        for (reader_id, view) in reported {
            reader_topologies.insert((*reader_id).to_string(), view.clone());
        }
        drop(completed);
        drop(reader_topologies);

        hosts.iter().map(|h| h.host.clone()).collect()
    }

    #[test]
    fn readers_reporting_the_same_hosts_in_a_different_order_agree() {
        let monitor = make_monitor();
        let hosts = cluster_hosts();
        let mut shuffled = hosts.clone();
        shuffled.swap(0, 2);
        let mut rotated = hosts.clone();
        rotated.rotate_left(1);

        let submitted = stable_reader_fixture(
            &monitor,
            &[("i-2", hosts), ("i-3", shuffled), ("i-4", rotated)],
        );

        // Arming is recorded as the moment agreement began, so a window that survives the
        // check is the observable signal that the readers were taken to agree. Starting
        // the window now also keeps maturity out of reach, which this test is not about.
        let armed_at = nanos_since_start().max(1);
        monitor
            .shared
            .stable_topologies_start_ns
            .store(armed_at, Ordering::SeqCst);

        assert!(!check_stable_reader_topologies(
            &loop_context(&monitor),
            &submitted
        ));
        assert_eq!(
            monitor
                .shared
                .stable_topologies_start_ns
                .load(Ordering::SeqCst),
            armed_at
        );
    }

    #[test]
    fn readers_reporting_different_hosts_do_not_agree() {
        let monitor = make_monitor();
        let hosts = cluster_hosts();
        let mut short = hosts.clone();
        short.pop();

        let submitted = stable_reader_fixture(&monitor, &[("i-2", hosts), ("i-3", short)]);

        monitor
            .shared
            .stable_topologies_start_ns
            .store(nanos_since_start().max(1), Ordering::SeqCst);

        assert!(!check_stable_reader_topologies(
            &loop_context(&monitor),
            &submitted
        ));
        assert_eq!(
            monitor
                .shared
                .stable_topologies_start_ns
                .load(Ordering::SeqCst),
            0
        );
    }

    #[test]
    fn a_stable_reader_topology_is_published_without_a_harvested_connection() {
        let monitor = make_monitor();
        let reader = HostSpec::new("r1".into(), "r1.com".into(), 5432, HostRole::Reader, 0);
        let hosts = vec![reader.clone()];
        monitor
            .shared
            .reader_topologies_by_id
            .lock()
            .insert(reader.host_id.clone(), hosts.clone());

        let ctx = loop_context(&monitor);
        let generation_before = *monitor.topology_watch_tx.borrow();

        // No worker has handed off a connection, so panic mode cannot be left yet.
        assert!(!publish_stable_reader_topology(&ctx, &hosts));

        // The topology is still published: a refresh blocked on this generation
        // would otherwise spend its whole timeout waiting for an agreed topology.
        assert_ne!(*monitor.topology_watch_tx.borrow(), generation_before);
        assert_eq!(monitor.get_stored_hosts().map(|h| h.len()), Some(1));
        assert!(!monitor.request_to_update.load(Ordering::SeqCst));
    }

    #[test]
    fn a_restricted_monitor_publishes_an_unconfirmed_writer_as_a_reader() {
        let monitor = make_restricted_monitor();
        let hosts = cluster_hosts();
        let ctx = loop_context(&monitor);

        publish_stable_reader_topology(&ctx, &hosts);

        let stored = monitor.get_stored_hosts().expect("topology was published");
        assert_eq!(stored.len(), hosts.len());
        assert!(
            stored.iter().all(|h| h.role == HostRole::Reader),
            "a writer no probe confirmed must not be published as the writer"
        );
    }

    #[test]
    fn a_restricted_monitor_keeps_a_writer_a_probe_confirmed() {
        let monitor = make_restricted_monitor();
        let hosts = cluster_hosts();
        let writer = hosts
            .iter()
            .find(|h| h.role == HostRole::Writer)
            .expect("the fixture has a writer")
            .clone();
        *monitor.shared.writer_host_spec.lock() = Some(writer.clone());
        let ctx = loop_context(&monitor);

        publish_stable_reader_topology(&ctx, &hosts);

        let stored = monitor.get_stored_hosts().expect("topology was published");
        let published_writer = stored.iter().find(|h| h.role == HostRole::Writer);
        assert_eq!(
            published_writer.map(|h| h.host.as_str()),
            Some(writer.host.as_str())
        );
    }

    /// Without a restriction an unconfirmed writer may just be a node the monitor has not
    /// reached yet, and the next refresh can reach it wherever it is.
    #[test]
    fn an_unrestricted_monitor_publishes_an_unconfirmed_writer_unchanged() {
        let monitor = make_monitor();
        let hosts = cluster_hosts();
        let ctx = loop_context(&monitor);

        publish_stable_reader_topology(&ctx, &hosts);

        let stored = monitor.get_stored_hosts().expect("topology was published");
        assert_eq!(
            stored.iter().filter(|h| h.role == HostRole::Writer).count(),
            1
        );
    }

    #[test]
    fn update_topology_cache_static_increments_generation() {
        let monitor = make_monitor();
        let gen_before = *monitor.topology_watch_rx.borrow();
        store_topology(&monitor, &[test_host_spec()]);
        let gen_after = *monitor.topology_watch_rx.borrow();
        assert_eq!(gen_after, gen_before + 1);
    }

    #[test]
    fn clear_topology_cache_removes_stored_hosts() {
        let monitor = make_monitor();
        store_topology(&monitor, &[test_host_spec()]);
        assert!(monitor.get_stored_hosts().is_some());

        monitor.clear_topology_cache();
        assert!(monitor.get_stored_hosts().is_none());
    }

    #[test]
    fn reset_clears_topology_and_sets_request_to_update() {
        let monitor = make_monitor();
        store_topology(&monitor, &[test_host_spec()]);
        *monitor.shared.writer_host_spec.lock() = Some(test_host_spec());

        monitor.reset();

        assert!(monitor.get_stored_hosts().is_none());
        assert!(monitor.request_to_update.load(Ordering::SeqCst));
        assert!(monitor.shared.writer_host_spec.lock().is_none());
    }

    // ─── force_refresh tests ────────────────────────────────────────────────────

    #[tokio::test]
    async fn force_refresh_returns_error_on_fatal_error() {
        let monitor = make_monitor();
        monitor
            .shared
            .record_fatal_error("DNS misconfiguration".to_string());

        let result = monitor.force_refresh(false, 1000).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.to_string().contains("DNS misconfiguration"));
    }

    #[tokio::test]
    async fn force_refresh_returns_error_when_fatal_error_recorded_while_waiting() {
        let monitor = Arc::new(make_monitor());
        // A stored topology makes the failure mode visible: without the post-wake
        // check the wait returns these hosts instead of surfacing the error.
        store_topology(&monitor, &[test_host_spec()]);

        let waiter = {
            let m = Arc::clone(&monitor);
            tokio::spawn(async move { m.force_refresh(false, 5_000).await })
        };

        tokio::time::sleep(Duration::from_millis(50)).await;
        monitor
            .shared
            .record_fatal_error("DNS misconfiguration".to_string());
        monitor.topology_watch_tx.send_modify(|g| *g += 1);

        let result = waiter.await.unwrap();
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.to_string().contains("DNS misconfiguration"));
    }

    #[tokio::test]
    async fn force_refresh_with_zero_timeout_returns_stored_hosts() {
        let monitor = make_monitor();
        store_topology(&monitor, &[test_host_spec()]);

        let result = monitor.force_refresh(false, 0).await;
        assert!(result.is_ok());
        let hosts = result.unwrap().unwrap();
        assert_eq!(hosts.len(), 1);
        assert_eq!(hosts[0].host_id, "instance-1");
    }

    #[tokio::test]
    async fn force_refresh_times_out_when_no_topology_update() {
        let monitor = make_monitor();
        // No background loop running, so topology won't update.
        let result = monitor.force_refresh(false, 50).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.to_string().contains("not updated within"));
    }

    #[tokio::test]
    async fn force_refresh_with_verify_writer_clears_writer_spec() {
        let monitor = make_monitor();
        *monitor.shared.writer_host_spec.lock() = Some(test_host_spec());

        // force_refresh with verify_writer=true should clear the writer.
        // It will timeout since no loop is running, but the writer should be cleared.
        let _ = monitor.force_refresh(true, 50).await;
        assert!(monitor.shared.writer_host_spec.lock().is_none());
        assert!(
            monitor
                .shared
                .drop_monitoring_connection
                .load(Ordering::SeqCst)
        );
    }

    // ─── select_best_connection tests ───────────────────────────────────────────

    #[test]
    fn select_best_connection_returns_none_when_empty() {
        let shared = MonitorSharedState::new();
        let writer = test_host_spec();
        assert!(select_best_connection(&shared, &writer).is_none());
    }

    // ─── update_hosts_availability tests ────────────────────────────────────────

    #[test]
    fn update_hosts_availability_marks_available_and_not_available() {
        let shared = MonitorSharedState::new();
        let host1 = HostSpec::new("h1".into(), "h1.com".into(), 5432, HostRole::Reader, 0);
        let host2 = HostSpec::new("h2".into(), "h2.com".into(), 5432, HostRole::Reader, 0);

        shared
            .reader_topologies_by_id
            .lock()
            .insert("h1".to_string(), vec![host1.clone()]);

        let hosts = vec![host1.clone(), host2.clone()];
        update_hosts_availability(&hosts, &shared);

        assert_eq!(hosts[0].availability(), HostAvailability::Available);
        assert_eq!(hosts[1].availability(), HostAvailability::NotAvailable);
    }

    // ─── connect_with_timeout tests ─────────────────────────────────────────────

    #[tokio::test]
    async fn connect_with_timeout_respects_timeout() {
        let slow_connect: MonitoringConnectFn = Arc::new(|_host, _props| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Err(Error::timeout("should not reach here"))
            })
        });

        let mut props = Properties::new();
        props.set("connect_timeout", "50");

        let start = Instant::now();
        let result = connect_with_timeout(&slow_connect, test_host_spec(), &props).await;
        let elapsed = start.elapsed();

        assert!(result.is_err());
        assert!(elapsed < Duration::from_secs(1));
        assert!(result.err().unwrap().to_string().contains("timed out"));
    }

    #[tokio::test]
    async fn connect_with_timeout_uses_default_5s_when_no_prop() {
        // Verify that without a connect_timeout property, the function uses the
        // 5000ms default. We use a 100ms sleep connect_fn so that if the timeout
        // were incorrectly set to 0 or very small, it would fail.
        let connect: MonitoringConnectFn = Arc::new(|_host, _props| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                Err(Error::timeout("deliberate test failure"))
            })
        });

        let props = Properties::new();
        let result = connect_with_timeout(&connect, test_host_spec(), &props).await;
        // Should NOT have timed out (100ms < 5000ms default), so the error
        // should be from the connect_fn itself, not "timed out".
        assert!(result.is_err());
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("deliberate test failure")
        );
    }
}
