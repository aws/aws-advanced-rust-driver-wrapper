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

//! Blue/Green Status Provider — one instance per bgd_id, stored in StorageService.
//!
//! Manages two monitors (source + target), processes their status callbacks,
//! maintains the state machine, and produces `BlueGreenSummaryStatus`.
//! Multiple plugin instances share the same provider via `StorageService`.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use jiff::Timestamp;
use parking_lot::Mutex;
use tokio::sync::watch;

use crate::core_services_container::CoreServicesContainer;
use crate::host_info::HostSpec;
use crate::host_list_provider::MonitoringConnectFn;
use crate::monitoring::blue_green::{
    BlueGreenMonitorConfig, BlueGreenPhase, BlueGreenRole, BlueGreenStatusMonitor,
    InterimBlueGreenStatus, IntervalRate, MonitorConnectFn, StatusCheckIntervalMap, StatusProvider,
};
use crate::properties::{Properties, WrapperProperty};
use crate::property_definition;
use crate::rds_utils;

use super::status::remove_green_instance_prefix;
use super::types::{
    BlueGreenSummaryStatus, ConnectAction, ConnectRoutingRule, ExecuteAction, ExecuteRoutingRule,
    IamHostPlan,
};

// ─── Global Registry ────────────────────────────────────────────────────────

/// Get or create a `BlueGreenStatusProvider` for the given `bgd_id`.
/// Stored in the provided `StorageService`.
#[allow(clippy::too_many_arguments)]
pub fn get_or_create_provider(
    storage: &crate::storage::StorageService,
    bgd_id: &str,
    initial_host: HostSpec,
    props: Properties,
    connection_provider: MonitorConnectFn,
    monitoring_connect_fn: MonitoringConnectFn,
    database_dialect: crate::database_dialect::DatabaseDialect,
    core_services: Arc<CoreServicesContainer>,
) -> Arc<BlueGreenStatusProvider> {
    storage.get_or_create_blue_green_provider(bgd_id, || {
        Arc::new(BlueGreenStatusProvider::new(
            bgd_id.to_string(),
            initial_host,
            props,
            connection_provider,
            monitoring_connect_fn,
            database_dialect,
            core_services,
        ))
    })
}

// ─── Configuration Constants ────────────────────────────────────────────────

const DEFAULT_BASELINE_MS: u64 = 60_000;
const DEFAULT_INCREASED_MS: u64 = 1_000;
const DEFAULT_HIGH_MS: u64 = 100;
const DEFAULT_SHUTDOWN_TIMEOUT_MS: u64 = 5_000;
const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_SOCKET_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_SWITCHOVER_TIMEOUT_MS: u64 = 180_000; // 3 minutes
const DEFAULT_DEPLOYMENT_REMOVED_GRACE_MS: u64 = 30_000;

use crate::property_definition::BLUE_GREEN_MONITORING_PREFIX as MONITORING_PROPERTY_PREFIX;

pub const BG_INTERVAL_BASELINE_MS: WrapperProperty = WrapperProperty::new(
    "bg_baseline_ms",
    Some("60000"),
    "Baseline Blue/Green Deployment status checking interval (in msec).",
);

pub const BG_INTERVAL_INCREASED_MS: WrapperProperty = WrapperProperty::new(
    "bg_increased_ms",
    Some("1000"),
    "Increased Blue/Green Deployment status checking interval (in msec).",
);

pub const BG_INTERVAL_HIGH_MS: WrapperProperty = WrapperProperty::new(
    "bg_high_ms",
    Some("100"),
    "High Blue/Green Deployment status checking interval (in msec).",
);

pub const BG_SWITCHOVER_TIMEOUT_MS: WrapperProperty = WrapperProperty::new(
    "bg_switchover_timeout_ms",
    Some("180000"),
    "Blue/Green Deployment switchover timeout (in msec).",
);
pub const BG_DEPLOYMENT_REMOVED_GRACE_MS: WrapperProperty = WrapperProperty::new(
    "bg_deployment_removed_grace_ms",
    Some("30000"),
    "Time (in msec) that a Blue/Green Deployment must stay absent from the status \
     information reported by the blue database before the monitoring context is reset.",
);

pub const BG_DROP_BLUE_CONNECTIONS: WrapperProperty = WrapperProperty::new(
    "bg_drop_blue_connections",
    Some("true"),
    "If set to true, allows dropping all connections to blue cluster when Blue/Green switchover starts.",
);

/// Build monitoring connection properties by applying the `blue_green_monitoring_`
/// prefix overrides and setting default connect and socket timeouts.
///
/// Used for both the status connections and the dedicated topology provider, so the
/// two stay in sync.
pub(crate) fn build_monitoring_properties(props: &Properties) -> Properties {
    let mut monitoring_props = props.clone();

    // Apply prefixed overrides: `blue_green_monitoring_X` overrides `X`
    let (overrides, prefixed_keys): (Vec<_>, Vec<_>) = props
        .iter()
        .filter(|(k, _)| k.starts_with(MONITORING_PROPERTY_PREFIX))
        .map(|(k, v)| {
            let stripped_key = k[MONITORING_PROPERTY_PREFIX.len()..].to_string();
            ((stripped_key, v.to_string()), k.to_string())
        })
        .unzip();

    for (key, value) in overrides {
        monitoring_props.set(key, value);
    }
    for key in prefixed_keys {
        monitoring_props.remove(&key);
    }

    // Set defaults for timeouts if not already specified
    for (prop, default_ms) in [
        (
            &property_definition::CONNECT_TIMEOUT,
            DEFAULT_CONNECT_TIMEOUT_MS,
        ),
        (
            &property_definition::SOCKET_TIMEOUT,
            DEFAULT_SOCKET_TIMEOUT_MS,
        ),
    ] {
        if monitoring_props.get(prop.name).is_none() {
            monitoring_props.set(prop.name, default_ms.to_string());
        }
    }

    // Signal that monitor connections should bypass routing
    monitoring_props.set(
        crate::plugins::blue_green_plugin::BG_SKIP_ROUTING_IN_FORCE_CONNECT,
        "true".to_string(),
    );

    monitoring_props
}

/// Resolve the connect timeout for monitor connections from the monitoring
/// properties, falling back to the default when absent or unusable.
fn resolve_connect_timeout(monitoring_props: &Properties) -> Duration {
    Duration::from_millis(
        property_definition::CONNECT_TIMEOUT
            .get_positive_ms(monitoring_props, DEFAULT_CONNECT_TIMEOUT_MS),
    )
}

/// Resolve the per-query timeout for monitor status and topology queries from
/// `socket_timeout`, falling back to the default when absent or unusable.
fn resolve_socket_timeout(monitoring_props: &Properties) -> Duration {
    Duration::from_millis(
        property_definition::SOCKET_TIMEOUT
            .get_positive_ms(monitoring_props, DEFAULT_SOCKET_TIMEOUT_MS),
    )
}

// ─── BlueGreenStatusProvider ────────────────────────────────────────────────

pub struct BlueGreenStatusProvider {
    source_monitor: Mutex<Option<Arc<BlueGreenStatusMonitor>>>,
    target_monitor: Mutex<Option<Arc<BlueGreenStatusMonitor>>>,
    inner: Arc<ProviderState>,
    initial_host: Mutex<HostSpec>,
    props: Mutex<Properties>,
    connection_provider: Mutex<MonitorConnectFn>,
    monitoring_connect_fn: Mutex<MonitoringConnectFn>,
    database_dialect: crate::database_dialect::DatabaseDialect,
}

struct PhaseTimeEntry {
    event: String,
    timestamp: Timestamp,
    monotonic: Instant,
}

struct ProviderState {
    bgd_id: String,
    source_status: Mutex<Option<InterimBlueGreenStatus>>,
    target_status: Mutex<Option<InterimBlueGreenStatus>>,
    latest_phase: Mutex<BlueGreenPhase>,
    rollback: Mutex<bool>,

    blue_dns_update_completed: Mutex<bool>,
    green_dns_removed: Mutex<bool>,
    green_topology_changed: Mutex<bool>,
    all_green_nodes_changed_name: AtomicBool,

    role_by_host: Mutex<HashMap<String, BlueGreenRole>>,
    corresponding_nodes: Mutex<HashMap<String, (String, Option<String>)>>,
    host_ip_addresses: Mutex<HashMap<String, Option<IpAddr>>>,

    /// The published routing status, carried on a watch channel so the value and
    /// its change notification are the same primitive. Readers waiting for a
    /// phase change await `Receiver::changed()` rather than polling, and cannot
    /// observe a status without also observing that it is current.
    status_tx: watch::Sender<Option<BlueGreenSummaryStatus>>,

    // IAM host tracking: green_host -> set of IAM hostnames successfully connected
    iam_host_successful_connects: Mutex<HashMap<String, HashSet<String>>>,

    // Switchover timer
    switchover_timeout: Duration,
    switchover_deadline: Mutex<Option<Instant>>,

    // Change detection hashing
    last_source_hash: Mutex<u64>,
    last_target_hash: Mutex<u64>,
    last_context_hash: Mutex<u64>,

    source_monitor: Mutex<Option<Weak<BlueGreenStatusMonitor>>>,
    target_monitor: Mutex<Option<Weak<BlueGreenStatusMonitor>>>,

    // Serialization lock — only one monitor callback processes at a time
    process_status_lock: tokio::sync::Mutex<()>,

    // Phase time tracking
    phase_times: Mutex<Vec<PhaseTimeEntry>>,
    has_active_switchover_phases: AtomicBool,

    // When the blue database stopped reporting the deployment after a finished
    // switchover. The context reset waits out `deployment_removed_grace` from here.
    deployment_absent_since: Mutex<Option<Instant>>,
    deployment_removed_grace: Duration,

    // Whether the blue database has ever reported a real phase for this deployment.
    // Absence counts as a deletion only after membership has been confirmed once.
    source_deployment_seen: AtomicBool,

    // Green topology recognized (one-time log)
    green_topology_recognized_logged: AtomicBool,

    // Signals that monitors need reinitialization after a switchover cycle completes
    needs_reinit: AtomicBool,

    // Incremented once per switchover, when the deployment enters IN_PROGRESS.
    // Connections record this value when they open; a connection whose recorded
    // value is lower than the current one was opened before a switchover began.
    //
    // Deliberately not cleared by `reset_context`: a connection opened during an
    // earlier deployment cycle must still be recognizable as stale afterwards.
    switchover_epoch: AtomicU64,

    // Blue (source) hostnames captured at the instant `switchover_epoch` was last
    // incremented. Frozen at that point so the staleness check does not depend on
    // live state that `reset_context` wipes once the deployment completes.
    stale_blue_hosts: Mutex<HashSet<String>>,

    // Set when the deployment enters IN_PROGRESS and consumed once the blue host
    // set is known. Deferred because `role_by_host` is updated later in the same
    // status pass, and may still be empty on the callback that first reports
    // IN_PROGRESS.
    stale_marking_pending: AtomicBool,

    // Whether the bg_drop_blue_connections setting is enabled
    drop_blue_connections_enabled: bool,

    core_services: Arc<CoreServicesContainer>,
}

impl BlueGreenStatusProvider {
    fn new(
        bgd_id: String,
        initial_host: HostSpec,
        props: Properties,
        connection_provider: MonitorConnectFn,
        monitoring_connect_fn: MonitoringConnectFn,
        database_dialect: crate::database_dialect::DatabaseDialect,
        core_services: Arc<CoreServicesContainer>,
    ) -> Self {
        let baseline_ms = BG_INTERVAL_BASELINE_MS.get_positive_ms(&props, DEFAULT_BASELINE_MS);
        let increased_ms = BG_INTERVAL_INCREASED_MS.get_positive_ms(&props, DEFAULT_INCREASED_MS);
        let high_ms = BG_INTERVAL_HIGH_MS.get_positive_ms(&props, DEFAULT_HIGH_MS);
        let switchover_timeout_ms =
            BG_SWITCHOVER_TIMEOUT_MS.get_positive_ms(&props, DEFAULT_SWITCHOVER_TIMEOUT_MS);
        let switchover_timeout = Duration::from_millis(switchover_timeout_ms);
        let deployment_removed_grace = Duration::from_millis(
            BG_DEPLOYMENT_REMOVED_GRACE_MS
                .get_positive_ms(&props, DEFAULT_DEPLOYMENT_REMOVED_GRACE_MS),
        );

        let drop_blue_connections_enabled = BG_DROP_BLUE_CONNECTIONS.get_bool(&props);

        let monitoring_props = build_monitoring_properties(&props);

        let inner = Arc::new(ProviderState {
            bgd_id: bgd_id.clone(),
            source_status: Mutex::new(None),
            target_status: Mutex::new(None),
            latest_phase: Mutex::new(BlueGreenPhase::NotCreated),
            rollback: Mutex::new(false),
            blue_dns_update_completed: Mutex::new(false),
            green_dns_removed: Mutex::new(false),
            green_topology_changed: Mutex::new(false),
            all_green_nodes_changed_name: AtomicBool::new(false),
            role_by_host: Mutex::new(HashMap::new()),
            corresponding_nodes: Mutex::new(HashMap::new()),
            host_ip_addresses: Mutex::new(HashMap::new()),
            status_tx: watch::Sender::new(None),
            iam_host_successful_connects: Mutex::new(HashMap::new()),
            switchover_timeout,
            switchover_deadline: Mutex::new(None),
            last_source_hash: Mutex::new(0),
            last_target_hash: Mutex::new(0),
            last_context_hash: Mutex::new(0),
            source_monitor: Mutex::new(None),
            target_monitor: Mutex::new(None),
            process_status_lock: tokio::sync::Mutex::new(()),
            phase_times: Mutex::new(Vec::new()),
            has_active_switchover_phases: AtomicBool::new(false),
            deployment_absent_since: Mutex::new(None),
            deployment_removed_grace,
            source_deployment_seen: AtomicBool::new(false),
            green_topology_recognized_logged: AtomicBool::new(false),
            needs_reinit: AtomicBool::new(false),
            switchover_epoch: AtomicU64::new(0),
            stale_blue_hosts: Mutex::new(HashSet::new()),
            stale_marking_pending: AtomicBool::new(false),
            drop_blue_connections_enabled,
            core_services: Arc::clone(&core_services),
        });

        let callback_inner = Arc::clone(&inner);
        let status_callback = Arc::new(PrepareStatusCallback {
            inner: callback_inner,
        });

        let interval_map = StatusCheckIntervalMap::new(
            Duration::from_millis(baseline_ms),
            Duration::from_millis(increased_ms),
            Duration::from_millis(high_ms),
        );

        let (source_monitor, target_monitor) = Self::create_monitor_pair(
            &status_callback,
            interval_map,
            &connection_provider,
            initial_host.clone(),
            monitoring_props,
            &bgd_id,
            &monitoring_connect_fn,
            database_dialect,
            &core_services,
        );

        if let (Some(src), Some(tgt)) = (&source_monitor, &target_monitor) {
            *inner.source_monitor.lock() = Some(Arc::downgrade(src));
            *inner.target_monitor.lock() = Some(Arc::downgrade(tgt));
        }

        Self {
            source_monitor: Mutex::new(source_monitor),
            target_monitor: Mutex::new(target_monitor),
            inner,
            initial_host: Mutex::new(initial_host),
            props: Mutex::new(props),
            connection_provider: Mutex::new(connection_provider),
            monitoring_connect_fn: Mutex::new(monitoring_connect_fn),
            database_dialect,
        }
    }

    pub fn start(&self) {
        if let Some(ref m) = *self.source_monitor.lock() {
            let _ = m.start();
        }
        if let Some(ref m) = *self.target_monitor.lock() {
            let _ = m.start();
        }
    }

    pub async fn stop(&self) {
        let source = self.source_monitor.lock().clone();
        if let Some(ref m) = source {
            m.stop().await;
        }
        let target = self.target_monitor.lock().clone();
        if let Some(ref m) = target {
            m.stop().await;
        }
    }

    pub fn bgd_id(&self) -> &str {
        &self.inner.bgd_id
    }

    pub fn database_dialect(&self) -> crate::database_dialect::DatabaseDialect {
        self.database_dialect
    }

    pub fn summary_status(&self) -> Option<BlueGreenSummaryStatus> {
        self.check_reinit();
        self.inner.enforce_switchover_timeout();
        self.inner.status_tx.borrow().clone()
    }

    /// A receiver for the published routing status. Awaiting `changed()` on it
    /// wakes as soon as the provider publishes, with no polling interval.
    pub fn status_receiver(&self) -> watch::Receiver<Option<BlueGreenSummaryStatus>> {
        self.inner.status_tx.subscribe()
    }

    /// Checks if monitors need reinitialization (after a full switchover cycle)
    /// and performs reinit if needed.
    fn check_reinit(&self) {
        if self
            .inner
            .needs_reinit
            .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.reinit_monitoring();
        }
    }

    /// Counter that advances once per switchover, provided `bg_drop_blue_connections`
    /// is enabled.
    ///
    /// A connection records this value when it opens. If the counter has advanced
    /// since then, the connection predates a switchover. Pair with
    /// [`is_stale_blue_host`](Self::is_stale_blue_host) to confirm the connection
    /// is actually on a blue host before acting.
    pub fn switchover_epoch(&self) -> u64 {
        self.inner.switchover_epoch.load(Ordering::Acquire)
    }

    /// Whether `host` was a blue (source) host at the instant the switchover
    /// counter last advanced.
    ///
    /// Answers from a snapshot frozen at that instant rather than from live state,
    /// so it keeps working after the deployment completes and the provider resets.
    /// Returns false once a rollback is detected, since blue remains the live
    /// cluster in that case.
    pub fn is_stale_blue_host(&self, host: &str) -> bool {
        self.inner
            .stale_blue_hosts
            .lock()
            .contains(&host.to_lowercase())
    }

    /// Register a successful IAM host connection. Called by the plugin when a
    /// substitute connect succeeds with a particular IAM hostname.
    pub fn register_iam_host(&self, connect_host: &str, iam_host: &str) {
        self.inner.register_iam_host(connect_host, iam_host);
    }

    /// A provider whose monitors are constructed but never started, for tests that
    /// need one only as a routing source and a reporting sink.
    #[cfg(test)]
    pub(crate) fn for_test(bgd_id: &str) -> Self {
        Self::new(
            bgd_id.to_string(),
            HostSpec::new(
                String::new(),
                "localhost".to_string(),
                5432,
                crate::host_info::HostRole::Writer,
                0,
            ),
            Properties::new(),
            super::tests::noop_connect_fn(),
            super::tests::noop_monitoring_connect_fn(),
            crate::database_dialect::DatabaseDialect::Unknown,
            super::tests::test_core_services(),
        )
    }

    /// Publishes `status` as if a monitor pass had produced it.
    #[cfg(test)]
    pub(crate) fn publish_for_test(&self, status: BlueGreenSummaryStatus) {
        let _ = self.inner.status_tx.send_replace(Some(status));
    }

    #[cfg(test)]
    pub(crate) fn all_green_nodes_changed_name(&self) -> bool {
        self.inner
            .all_green_nodes_changed_name
            .load(Ordering::Acquire)
    }

    /// Create a source + target monitor pair with the given shared parameters.
    #[allow(clippy::too_many_arguments)]
    fn create_monitor_pair(
        status_callback: &Arc<PrepareStatusCallback>,
        interval_map: StatusCheckIntervalMap,
        connection_provider: &MonitorConnectFn,
        initial_host: HostSpec,
        monitoring_props: Properties,
        bgd_id: &str,
        monitoring_connect_fn: &MonitoringConnectFn,
        database_dialect: crate::database_dialect::DatabaseDialect,
        core_services: &Arc<CoreServicesContainer>,
    ) -> (
        Option<Arc<BlueGreenStatusMonitor>>,
        Option<Arc<BlueGreenStatusMonitor>>,
    ) {
        let connection_timeout = resolve_connect_timeout(&monitoring_props);
        let query_timeout = resolve_socket_timeout(&monitoring_props);

        // Collection starts enabled. A monitor only keeps the endpoint names it reads
        // while `collect_topology` is set, and everything the plugin routes on is
        // derived from those names — the role map, the corresponding-node map, and so
        // every routing rule. The provider only enables the flag for the Created
        // phase, and it cannot do so until a monitor has already reported that phase,
        // so starting disabled means the first cycle's names are discarded. Worse, a
        // deployment that is already past Created when the driver starts never gets
        // the flag enabled at all, and routing stays empty for the whole switchover.
        let source_config = BlueGreenMonitorConfig {
            role: BlueGreenRole::Source,
            interval_map: interval_map.clone(),
            shutdown_timeout: Duration::from_millis(DEFAULT_SHUTDOWN_TIMEOUT_MS),
            connection_timeout,
            status_query_timeout: query_timeout,
            topology_query_timeout: query_timeout,
            status_provider: Arc::clone(status_callback) as Arc<dyn StatusProvider>,
            connection_provider: Arc::clone(connection_provider),
            database_dialect,
            initial_hosts: vec![initial_host.clone()],
            props: monitoring_props.clone(),
            collect_ip_addresses: true,
            collect_topology: true,
            use_ip_address: false,
            bgd_id: bgd_id.to_string(),
            monitoring_connect_fn: monitoring_connect_fn.clone(),
            core_services: Arc::clone(core_services),
        };

        let target_config = BlueGreenMonitorConfig {
            role: BlueGreenRole::Target,
            interval_map,
            shutdown_timeout: Duration::from_millis(DEFAULT_SHUTDOWN_TIMEOUT_MS),
            connection_timeout,
            status_query_timeout: query_timeout,
            topology_query_timeout: query_timeout,
            status_provider: Arc::clone(status_callback) as Arc<dyn StatusProvider>,
            connection_provider: Arc::clone(connection_provider),
            database_dialect,
            initial_hosts: vec![initial_host],
            props: monitoring_props,
            collect_ip_addresses: true,
            collect_topology: true,
            use_ip_address: false,
            bgd_id: bgd_id.to_string(),
            monitoring_connect_fn: monitoring_connect_fn.clone(),
            core_services: Arc::clone(core_services),
        };

        let source = BlueGreenStatusMonitor::new(source_config)
            .ok()
            .map(Arc::new);
        let target = BlueGreenStatusMonitor::new(target_config)
            .ok()
            .map(Arc::new);
        (source, target)
    }

    /// Reinitialize monitoring (stop old monitors, start fresh ones).
    /// Called after a switchover cycle completes to prepare for the next deployment.
    fn reinit_monitoring(&self) {
        // Stop old monitors — cancel synchronously first, then spawn async cleanup
        {
            let mut src = self.source_monitor.lock();
            if let Some(ref m) = *src {
                let monitor = Arc::clone(m);
                monitor.cancel();
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move { monitor.stop().await });
                }
            }
            *src = None;
        }
        {
            let mut tgt = self.target_monitor.lock();
            if let Some(ref m) = *tgt {
                let monitor = Arc::clone(m);
                monitor.cancel();
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move { monitor.stop().await });
                }
            }
            *tgt = None;
        }

        // Create fresh monitors
        let callback_inner = Arc::clone(&self.inner);
        let status_callback = Arc::new(PrepareStatusCallback {
            inner: callback_inner,
        });

        let initial_host = self.initial_host.lock().clone();
        let props = self.props.lock().clone();
        let connection_provider = self.connection_provider.lock().clone();

        let baseline_ms = BG_INTERVAL_BASELINE_MS.get_positive_ms(&props, DEFAULT_BASELINE_MS);
        let increased_ms = BG_INTERVAL_INCREASED_MS.get_positive_ms(&props, DEFAULT_INCREASED_MS);
        let high_ms = BG_INTERVAL_HIGH_MS.get_positive_ms(&props, DEFAULT_HIGH_MS);

        let interval_map = StatusCheckIntervalMap::new(
            Duration::from_millis(baseline_ms),
            Duration::from_millis(increased_ms),
            Duration::from_millis(high_ms),
        );

        let monitoring_props = build_monitoring_properties(&props);
        let monitoring_connect_fn = self.monitoring_connect_fn.lock().clone();

        let (new_source, new_target) = Self::create_monitor_pair(
            &status_callback,
            interval_map,
            &connection_provider,
            initial_host,
            monitoring_props,
            &self.inner.bgd_id,
            &monitoring_connect_fn,
            self.database_dialect,
            &self.inner.core_services,
        );

        if let (Some(src), Some(tgt)) = (&new_source, &new_target) {
            *self.inner.source_monitor.lock() = Some(Arc::downgrade(src));
            *self.inner.target_monitor.lock() = Some(Arc::downgrade(tgt));
        }

        if let Some(ref m) = new_source {
            let _ = m.start();
        }
        if let Some(ref m) = new_target {
            let _ = m.start();
        }

        *self.source_monitor.lock() = new_source;
        *self.target_monitor.lock() = new_target;
    }
}

// ─── Prepare Status Callback ────────────────────────────────────────────────

struct PrepareStatusCallback {
    inner: Arc<ProviderState>,
}

#[async_trait]
impl StatusProvider for PrepareStatusCallback {
    async fn prepare_status(
        &self,
        role: BlueGreenRole,
        status: &InterimBlueGreenStatus,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Serialize all processing under a single async lock
        let _guard = self.inner.process_status_lock.lock().await;

        log::debug!(
            "[bgd_id: '{}', {:?}] Interim status: phase={:?}, tracked_hosts={}, ip_changed={}, endpoints_removed={}, topology_changed={}",
            self.inner.bgd_id,
            role,
            status.phase,
            status.tracked_hostnames.len(),
            status.all_start_topology_ip_changed,
            status.all_start_topology_endpoints_removed,
            status.all_topology_changed,
        );

        // Check both status hash and context hash before deciding to skip
        let status_hash = ProviderState::compute_status_hash(status);
        let context_hash = self.inner.compute_context_hash();

        let previous_hash = match role {
            BlueGreenRole::Source => *self.inner.last_source_hash.lock(),
            BlueGreenRole::Target => *self.inner.last_target_hash.lock(),
        };
        let previous_context_hash = *self.inner.last_context_hash.lock();

        if previous_hash == status_hash && previous_context_hash == context_hash {
            // Already holding process_status_lock.
            self.inner.enforce_switchover_timeout_locked();
            self.inner.reset_when_rolled_back_locked();
            self.inner.reset_when_deployment_removed_locked();
            return Ok(());
        }

        // Update phase (must happen before storing the new status so that
        // rollback detection in update_phase can read the *previous* target
        // interim status).
        let old_phase = *self.inner.latest_phase.lock();
        self.inner.update_phase(role, status.phase);
        let new_phase = *self.inner.latest_phase.lock();

        // Store latest status (after update_phase so rollback detection works)
        match role {
            BlueGreenRole::Source => *self.inner.source_status.lock() = Some(status.clone()),
            BlueGreenRole::Target => *self.inner.target_status.lock() = Some(status.clone()),
        }

        // The blue database has confirmed the deployment exists. RDS provisions the
        // metadata on the two environments independently, so an absent blue report
        // before that is a deployment still arriving, not one that went away.
        if role == BlueGreenRole::Source
            && !matches!(
                status.phase,
                BlueGreenPhase::NotCreated | BlueGreenPhase::Unknown
            )
        {
            self.inner
                .source_deployment_seen
                .store(true, Ordering::Release);
        }

        // The phase is timed when it is published, in `store_summary`, so that events
        // recorded on the way there — the monitor reset and the blue-connection marking
        // below — precede it in the summary rather than trailing it.

        // Track active switchover phases
        if old_phase != new_phase
            && new_phase.is_active_switchover_or_completed()
            && !(new_phase == BlueGreenPhase::Completed && old_phase == BlueGreenPhase::NotCreated)
        {
            self.inner
                .has_active_switchover_phases
                .store(true, Ordering::Release);
        }

        // Publish monitor reset when entering Switchover (IN_PROGRESS)
        if new_phase == BlueGreenPhase::Switchover && old_phase != BlueGreenPhase::Switchover {
            self.inner.publish_monitor_reset("switchover start");
            self.inner.store_phase_time("Monitors reset - start");
            // Arm the staleness marking; it is applied below, once the blue host
            // set for this pass has been folded into `role_by_host`.
            if self.inner.drop_blue_connections_enabled {
                self.inner
                    .stale_marking_pending
                    .store(true, Ordering::Release);
            }
        }

        // Start switchover timer on Preparation
        if status.phase == BlueGreenPhase::Preparation
            || status.phase == BlueGreenPhase::Switchover
            || status.phase == BlueGreenPhase::Post
        {
            self.inner.start_switchover_timer();
        }

        // Merge IP addresses into provider-level map
        self.inner.merge_ip_addresses(status);

        // Update DNS flags
        self.inner.update_dns_flags(role, status);

        // Update role mapping
        self.inner.update_role_by_host(role, status);

        // Freeze the blue host set now that role_by_host reflects this pass.
        self.inner.mark_blue_connections_stale_if_pending();

        // Update corresponding nodes
        self.inner.update_corresponding_nodes();

        // Build summary status
        self.inner.update_summary_status();

        // Update monitors
        self.inner.update_monitors();

        // Store hashes after successful processing
        match role {
            BlueGreenRole::Source => *self.inner.last_source_hash.lock() = status_hash,
            BlueGreenRole::Target => *self.inner.last_target_hash.lock() = status_hash,
        }
        *self.inner.last_context_hash.lock() = self.inner.compute_context_hash();

        // Log green topology recognized (one-time readiness event)
        self.inner.log_green_topology_recognized();

        // Log current context (diagnostic state dump)
        self.inner.log_current_context();

        // Log final switchover summary
        self.inner.log_switchover_final_summary();

        self.inner.reset_when_rolled_back_locked();
        self.inner.reset_when_deployment_removed_locked();

        Ok(())
    }
}

// ─── Routing Context ─────────────────────────────────────────────────────────

/// The phase to publish together with the routing rules built for it. The phase is
/// produced by the same builder as the rules so the two can never disagree.
type RoutingDecision = (
    BlueGreenPhase,
    Vec<ConnectRoutingRule>,
    Vec<ExecuteRoutingRule>,
);

struct RoutingContext {
    phase: BlueGreenPhase,
    blue_dns_done: bool,
    green_dns_removed: bool,
    green_topology_changed: bool,
    all_green_nodes_changed_name: bool,
    role_by_host: HashMap<String, BlueGreenRole>,
    corresponding_nodes: HashMap<String, (String, Option<String>)>,
    host_ip_addresses: HashMap<String, Option<IpAddr>>,
}

// ─── ProviderState Logic ─────────────────────────────────────────────────────

impl ProviderState {
    fn update_phase(&self, role: BlueGreenRole, new_phase: BlueGreenPhase) {
        let mut latest = self.latest_phase.lock();
        let mut rollback = self.rollback.lock();

        // Unknown means the monitor had no status entries (transient or post-completion).
        // Skip phase processing entirely for this case.
        if new_phase == BlueGreenPhase::Unknown {
            return;
        }

        // Rollback detection: compare target's new phase against its OWN previous phase
        // (stored in target_status).
        if role == BlueGreenRole::Target
            && *latest != BlueGreenPhase::Completed
            && *latest != BlueGreenPhase::NotCreated
        {
            let previous_target_phase = self
                .target_status
                .lock()
                .as_ref()
                .map(|s| s.phase)
                .unwrap_or(BlueGreenPhase::NotCreated);

            // NotCreated is not a rollback. A deployment that rolls back reports itself
            // as AVAILABLE, which parses to Created; NotCreated is never a reported
            // state, and only arises when the status is absent. Absence is the expected
            // end state once a switchover finishes and the deployment's metadata is
            // dropped. Reading it as a rollback drags the phase backwards out of the
            // active range, which then suppresses the switchover timer and the
            // completion handling that depends on it.
            if previous_target_phase != BlueGreenPhase::NotCreated
                && previous_target_phase != BlueGreenPhase::Unknown
                && new_phase != BlueGreenPhase::NotCreated
                && new_phase < previous_target_phase
            {
                *rollback = true;
                log::info!(
                    "[bgd_id: '{}'] Blue/Green rollback detected: {:?} -> {:?}",
                    self.bgd_id,
                    previous_target_phase,
                    new_phase
                );
                self.clear_blue_connection_staleness();
            }
        }

        let old_phase = *latest;

        if !*rollback {
            if new_phase >= *latest {
                *latest = new_phase;
            }
        } else if new_phase < *latest {
            *latest = new_phase;
        }

        if old_phase != *latest {
            log::info!(
                "[bgd_id: '{}'] Blue/Green phase transition: {:?} -> {:?} (from {:?})",
                self.bgd_id,
                old_phase,
                *latest,
                role
            );
        }
    }

    fn update_dns_flags(&self, role: BlueGreenRole, status: &InterimBlueGreenStatus) {
        match role {
            BlueGreenRole::Source => {
                if !*self.blue_dns_update_completed.lock() && status.all_start_topology_ip_changed {
                    log::debug!(
                        "[bgd_id: '{}'] Blue DNS update completed: all source IPs have changed",
                        self.bgd_id
                    );
                    *self.blue_dns_update_completed.lock() = true;
                    self.store_phase_time("Blue DNS updated");
                }
            }
            BlueGreenRole::Target => {
                if !*self.green_dns_removed.lock() && status.all_start_topology_endpoints_removed {
                    log::debug!(
                        "[bgd_id: '{}'] Green DNS entries removed: all target endpoints unresolvable",
                        self.bgd_id
                    );
                    *self.green_dns_removed.lock() = true;
                    self.store_phase_time("Green DNS removed");
                }
                if !*self.green_topology_changed.lock() && status.all_topology_changed {
                    log::debug!(
                        "[bgd_id: '{}'] Green topology changed: all target nodes are new",
                        self.bgd_id
                    );
                    *self.green_topology_changed.lock() = true;
                    self.store_phase_time("Green topology changed");
                    self.publish_monitor_reset("green topology change");
                    self.store_phase_time("Monitors reset - green topology");
                }
            }
        }
    }

    fn publish_monitor_reset(&self, reason: &str) {
        use crate::events::MonitorResetEvent;

        let blue_endpoints: HashSet<String> = self
            .role_by_host
            .lock()
            .iter()
            .filter(|(_, r)| **r == BlueGreenRole::Source)
            .map(|(h, _)| h.clone())
            .collect();

        if blue_endpoints.is_empty() {
            return;
        }

        // Extract the RDS cluster ID from the writer cluster DNS endpoint so it
        // matches the cluster_id used by the ClusterTopologyMonitor. The monitor
        // registers with the short cluster ID (e.g., "my-cluster"), not the full
        // DNS hostname.
        let cluster_id = blue_endpoints
            .iter()
            .find(|h| rds_utils::is_writer_cluster_dns(h))
            .and_then(|h| rds_utils::get_rds_cluster_id(h))
            .or_else(|| blue_endpoints.iter().next().cloned())
            .unwrap_or_default();

        log::info!(
            "[bgd_id: '{}'] Publishing monitor reset event ({reason}): cluster_id={cluster_id}",
            self.bgd_id
        );
        self.core_services
            .event_publisher
            .publish(MonitorResetEvent::new(cluster_id, blue_endpoints));
    }

    fn update_role_by_host(&self, role: BlueGreenRole, status: &InterimBlueGreenStatus) {
        let mut role_map = self.role_by_host.lock();
        for host in &status.tracked_hostnames {
            role_map.insert(host.to_lowercase(), role);
        }
    }

    // Freeze the current blue host set and advance the switchover counter, marking
    // every connection opened before this point as stale.
    //
    // Does nothing until at least one blue host is known: the callback that first
    // reports IN_PROGRESS may arrive before any source topology has been folded in,
    // and advancing the counter against an empty set would mark connections stale
    // with no way to identify them. The pending flag keeps the attempt alive so a
    // later pass can complete it.
    fn mark_blue_connections_stale_if_pending(&self) {
        if !self.stale_marking_pending.load(Ordering::Acquire) {
            return;
        }

        let blue_hosts: HashSet<String> = self
            .role_by_host
            .lock()
            .iter()
            .filter(|(_, r)| **r == BlueGreenRole::Source)
            .map(|(h, _)| h.clone())
            .collect();

        if blue_hosts.is_empty() {
            return;
        }

        // Publish the snapshot before advancing the counter so no reader can observe
        // an advanced counter paired with a set that does not yet describe it.
        let host_count = blue_hosts.len();
        *self.stale_blue_hosts.lock() = blue_hosts;
        let epoch = self.switchover_epoch.fetch_add(1, Ordering::AcqRel) + 1;
        self.stale_marking_pending.store(false, Ordering::Release);

        self.store_phase_time("Blue connections marked stale");
        log::info!(
            "[bgd_id: '{}'] Marked connections to {host_count} blue host(s) as stale (switchover epoch {epoch}). \
             Each will be closed the next time it is used.",
            self.bgd_id
        );
    }

    // Cancel a pending or completed staleness marking. Called on rollback, where
    // blue remains the live cluster and its connections were never stale.
    //
    // The counter is left where it is — connections stamped before the rollback
    // stay consistent with connections opened after it, and clearing the host set
    // is enough to make the check inert.
    fn clear_blue_connection_staleness(&self) {
        self.stale_marking_pending.store(false, Ordering::Release);
        let had_hosts = !self.stale_blue_hosts.lock().is_empty();
        self.stale_blue_hosts.lock().clear();
        if had_hosts {
            log::info!(
                "[bgd_id: '{}'] Rollback detected: blue connections are no longer considered stale",
                self.bgd_id
            );
        }
    }

    // Merge IP addresses from interim status into provider-level map
    fn merge_ip_addresses(&self, status: &InterimBlueGreenStatus) {
        let mut ip_map = self.host_ip_addresses.lock();
        for (host, ip) in &status.baseline_ip_map {
            ip_map.insert(host.to_lowercase(), Some(*ip));
        }
    }

    // Build blue→green node map using baseline topology and host patterns.
    // Handles writer/reader cluster, custom cluster, and instance endpoints.
    // Uses writer_host info to properly map writer→writer, readers→readers (round-robin).
    fn update_corresponding_nodes(&self) {
        let source_status = self.source_status.lock();
        let target_status = self.target_status.lock();

        let (source, target) = match (source_status.as_ref(), target_status.as_ref()) {
            (Some(s), Some(t)) => (s, t),
            _ => {
                self.corresponding_nodes.lock().clear();
                return;
            }
        };

        if source.tracked_hostnames.is_empty() || target.tracked_hostnames.is_empty() {
            self.corresponding_nodes.lock().clear();
            return;
        }

        let mut nodes: HashMap<String, (String, Option<String>)> = HashMap::new();

        // Map cluster writer endpoints
        let source_writer = source
            .tracked_hostnames
            .iter()
            .find(|h| rds_utils::is_writer_cluster_dns(h));
        let target_writer = target
            .tracked_hostnames
            .iter()
            .find(|h| rds_utils::is_writer_cluster_dns(h));

        if let (Some(sw), Some(tw)) = (source_writer, target_writer) {
            nodes.insert(sw.to_lowercase(), (sw.clone(), Some(tw.clone())));
        }

        // Map cluster reader endpoints
        let source_reader = source
            .tracked_hostnames
            .iter()
            .find(|h| rds_utils::is_reader_cluster_dns(h));
        let target_reader = target
            .tracked_hostnames
            .iter()
            .find(|h| rds_utils::is_reader_cluster_dns(h));

        if let (Some(sr), Some(tr)) = (source_reader, target_reader) {
            nodes.insert(sr.to_lowercase(), (sr.clone(), Some(tr.clone())));
        }

        // Map custom cluster endpoints by matching cluster names (sans green prefix)
        let source_custom: Vec<&String> = source
            .tracked_hostnames
            .iter()
            .filter(|h| rds_utils::is_rds_custom_cluster_dns(h))
            .collect();
        let target_custom: Vec<&String> = target
            .tracked_hostnames
            .iter()
            .filter(|h| rds_utils::is_rds_custom_cluster_dns(h))
            .collect();

        for src_custom in &source_custom {
            if let Some(src_cluster_name) = rds_utils::get_rds_cluster_id(src_custom) {
                let matching_target = target_custom.iter().find(|tc| {
                    if let Some(tgt_cluster_name) = rds_utils::get_rds_cluster_id(tc) {
                        src_cluster_name == remove_green_instance_prefix(&tgt_cluster_name)
                    } else {
                        false
                    }
                });
                if let Some(tc) = matching_target {
                    nodes.insert(
                        src_custom.to_lowercase(),
                        ((*src_custom).clone(), Some((*tc).clone())),
                    );
                }
            }
        }

        // Map instance endpoints using writer/reader separation.
        // The writer_host field from each monitor tells us which instance is the writer.
        let source_writer_host = source.writer_host.as_deref().map(str::to_lowercase);
        let target_writer_host = target.writer_host.as_deref().map(str::to_lowercase);

        let mut source_instances: Vec<&String> = source
            .baseline_topology
            .iter()
            .filter(|h| rds_utils::is_rds_instance(h))
            .collect();
        source_instances.sort();

        let mut target_instances: Vec<&String> = target
            .baseline_topology
            .iter()
            .filter(|h| rds_utils::is_rds_instance(h))
            .collect();
        target_instances.sort();

        // Separate writer from readers for proper mapping
        let source_writer_inst = source_instances
            .iter()
            .find(|h| source_writer_host.as_deref() == Some(&h.to_lowercase()))
            .cloned();
        let target_writer_inst = target_instances
            .iter()
            .find(|h| target_writer_host.as_deref() == Some(&h.to_lowercase()))
            .cloned();

        let source_reader_insts: Vec<&String> = source_instances
            .iter()
            .filter(|h| source_writer_host.as_deref() != Some(&h.to_lowercase()))
            .cloned()
            .collect();
        let target_reader_insts: Vec<&String> = target_instances
            .iter()
            .filter(|h| target_writer_host.as_deref() != Some(&h.to_lowercase()))
            .cloned()
            .collect();

        // Map writer → writer
        if let Some(sw) = source_writer_inst {
            nodes.insert(sw.to_lowercase(), (sw.clone(), target_writer_inst.cloned()));
        }

        // Map readers → readers (round-robin), or to writer if no green readers
        if !source_reader_insts.is_empty() {
            if !target_reader_insts.is_empty() {
                for (i, src) in source_reader_insts.iter().enumerate() {
                    let tgt = target_reader_insts[i % target_reader_insts.len()];
                    nodes.insert((*src).to_lowercase(), ((*src).clone(), Some(tgt.clone())));
                }
            } else {
                // No green readers — map all blue readers to green writer
                let tw: Option<String> = target_writer_inst.cloned();
                for src in &source_reader_insts {
                    nodes.insert((*src).to_lowercase(), ((*src).clone(), tw.clone()));
                }
            }
        }

        *self.corresponding_nodes.lock() = nodes;
    }

    fn update_monitors(&self) {
        // Read the published phase rather than the raw one so monitor configuration
        // agrees with the routing currently in effect.
        let phase = self
            .status_tx
            .borrow()
            .as_ref()
            .map(|s| s.phase)
            .unwrap_or(BlueGreenPhase::NotCreated);
        let rollback = *self.rollback.lock();
        let dns_propagated =
            *self.blue_dns_update_completed.lock() && *self.green_dns_removed.lock();

        let source = self
            .source_monitor
            .lock()
            .as_ref()
            .and_then(|w| w.upgrade());
        let target = self
            .target_monitor
            .lock()
            .as_ref()
            .and_then(|w| w.upgrade());
        let monitors: Vec<Arc<BlueGreenStatusMonitor>> =
            [source, target].into_iter().flatten().collect();

        // The phase drives the polling rate and the collection flags, and the monitors
        // are reached through Weak handles. Both are worth recording: a phase that is
        // not the one just published, or a count below two, means the settings below
        // are being applied to nothing.
        log::debug!(
            "[bgd_id: '{}'] update_monitors: published phase={:?}, monitors resolved={}",
            self.bgd_id,
            phase,
            monitors.len()
        );

        match phase {
            BlueGreenPhase::NotCreated | BlueGreenPhase::Unknown => {
                for m in &monitors {
                    m.set_interval_rate(IntervalRate::Baseline);
                    m.set_collect_ip_addresses(false);
                    m.set_collect_topology(false);
                    m.set_use_ip_address(false);
                }
            }
            BlueGreenPhase::Created => {
                for m in &monitors {
                    m.set_interval_rate(IntervalRate::Increased);
                    m.set_collect_ip_addresses(true);
                    m.set_collect_topology(true);
                    m.set_use_ip_address(false);
                    if rollback {
                        m.reset_collected_data();
                    }
                }
            }
            BlueGreenPhase::Preparation | BlueGreenPhase::Switchover | BlueGreenPhase::Post => {
                for m in &monitors {
                    m.set_interval_rate(IntervalRate::High);
                    m.set_collect_ip_addresses(false);
                    m.set_collect_topology(false);
                    // A name: an address cannot satisfy TLS server-identity
                    // verification, and an address attempt has no fallback to the name.
                    m.set_use_ip_address(false);
                }
            }
            BlueGreenPhase::Completed => {
                for m in &monitors {
                    m.set_interval_rate(IntervalRate::Baseline);
                    m.set_collect_ip_addresses(false);
                    m.set_collect_topology(false);
                    m.set_use_ip_address(false);
                    if dns_propagated {
                        m.reset_collected_data();
                    }
                }
            }
        }
    }

    fn update_summary_status(&self) {
        let phase = *self.latest_phase.lock();
        let blue_dns_done = *self.blue_dns_update_completed.lock();
        let green_dns_removed = *self.green_dns_removed.lock();
        let green_topology_changed = *self.green_topology_changed.lock();
        let all_green_nodes_changed_name =
            self.all_green_nodes_changed_name.load(Ordering::Acquire);
        let role_by_host = self.role_by_host.lock().clone();
        let corresponding_nodes = self.corresponding_nodes.lock().clone();
        let host_ip_addresses = self.host_ip_addresses.lock().clone();

        let ctx = RoutingContext {
            phase,
            blue_dns_done,
            green_dns_removed,
            green_topology_changed,
            all_green_nodes_changed_name,
            role_by_host,
            corresponding_nodes,
            host_ip_addresses,
        };

        // Evaluate the switchover timeout once per status update rather than inside
        // each routing builder. On expiry the phase is advanced to its terminal value
        // — Created when rolling back, Completed otherwise — so later status updates
        // stop producing switchover routing.
        let effective_phase = if self.is_switchover_timer_expired()
            && matches!(
                phase,
                BlueGreenPhase::Preparation | BlueGreenPhase::Switchover | BlueGreenPhase::Post
            ) {
            log::warn!(
                "[bgd_id: '{}'] Blue/Green switchover timeout expired during routing: forcing completion",
                self.bgd_id
            );
            let rollback = *self.rollback.lock();
            let timeout_phase = if rollback {
                BlueGreenPhase::Created
            } else {
                BlueGreenPhase::Completed
            };
            *self.latest_phase.lock() = timeout_phase;
            // The terminal phase is timed by `store_summary` once it is published.
            timeout_phase
        } else {
            phase
        };

        let (published_phase, connect_routing, execute_routing) = match effective_phase {
            BlueGreenPhase::NotCreated | BlueGreenPhase::Unknown => {
                (BlueGreenPhase::NotCreated, Vec::new(), Vec::new())
            }
            BlueGreenPhase::Created => self.get_status_of_created(&ctx),
            BlueGreenPhase::Preparation => self.get_status_of_preparation(&ctx),
            BlueGreenPhase::Switchover => self.get_status_of_in_progress(&ctx),
            BlueGreenPhase::Post => self.get_status_of_post(&ctx),
            BlueGreenPhase::Completed => self.get_status_of_completed(&ctx),
        };

        let mut ctx = ctx;
        ctx.phase = published_phase;

        // When switchover is fully complete (DNS propagated), clear corresponding nodes
        // from the summary snapshot so the plugin stops using stale mappings.
        // The internal map is preserved until reset_context runs.
        if effective_phase == BlueGreenPhase::Completed
            && ctx.blue_dns_done
            && ctx.green_dns_removed
        {
            ctx.corresponding_nodes.clear();
        }

        self.store_summary(ctx, connect_routing, execute_routing);
    }

    fn get_status_of_created(&self, _ctx: &RoutingContext) -> RoutingDecision {
        (BlueGreenPhase::Created, Vec::new(), Vec::new())
    }

    fn get_status_of_preparation(&self, _ctx: &RoutingContext) -> RoutingDecision {
        (BlueGreenPhase::Preparation, Vec::new(), Vec::new())
    }

    fn get_status_of_in_progress(&self, ctx: &RoutingContext) -> RoutingDecision {
        let mut connect_routing = Vec::new();
        let mut execute_routing = Vec::new();

        // Suspend all source and target connections
        connect_routing.push(ConnectRoutingRule {
            host_match: None,
            role_match: Some(BlueGreenRole::Source),
            action: ConnectAction::Suspend,
        });
        connect_routing.push(ConnectRoutingRule {
            host_match: None,
            role_match: Some(BlueGreenRole::Target),
            action: ConnectAction::Suspend,
        });

        // Suspend connections addressed by IP rather than by endpoint name. These
        // carry no role, since a caller connecting to a literal IP has no hostname
        // for the role map to key on.
        let mut seen_ips: HashSet<String> = HashSet::new();
        for ip in ctx.host_ip_addresses.values().flatten() {
            let ip_str = ip.to_string();
            if seen_ips.insert(ip_str.clone()) {
                connect_routing.push(ConnectRoutingRule {
                    host_match: Some(ip_str),
                    role_match: None,
                    action: ConnectAction::Suspend,
                });
            }
        }

        // Suspend all executes for source and target
        execute_routing.push(ExecuteRoutingRule {
            host_match: None,
            role_match: Some(BlueGreenRole::Source),
            action: ExecuteAction::Suspend,
        });
        execute_routing.push(ExecuteRoutingRule {
            host_match: None,
            role_match: Some(BlueGreenRole::Target),
            action: ExecuteAction::Suspend,
        });

        // Suspend executes on connections addressed by IP.
        for ip_str in &seen_ips {
            execute_routing.push(ExecuteRoutingRule {
                host_match: Some(ip_str.clone()),
                role_match: None,
                action: ExecuteAction::Suspend,
            });
        }

        (BlueGreenPhase::Switchover, connect_routing, execute_routing)
    }

    fn get_status_of_post(&self, ctx: &RoutingContext) -> RoutingDecision {
        let mut connect_routing = Vec::new();

        if !ctx.blue_dns_done || !ctx.all_green_nodes_changed_name {
            for (host, role) in &ctx.role_by_host {
                if *role != BlueGreenRole::Source {
                    continue;
                }
                if !ctx.corresponding_nodes.contains_key(host) {
                    continue;
                }
                if let Some((_, Some(target_host))) = ctx.corresponding_nodes.get(host) {
                    connect_routing.push(ConnectRoutingRule {
                        host_match: Some(host.clone()),
                        role_match: Some(BlueGreenRole::Source),
                        action: ConnectAction::Substitute {
                            // A name: an address cannot satisfy TLS server-identity
                            // verification, and the routing layer cannot see the config.
                            target_host: target_host.clone(),
                            // Gated on the blue host being a single instance: only then
                            // does a green node have one blue name to assume.
                            iam_hosts: self
                                .green_iam_plan(target_host, rds_utils::is_rds_instance(host)),
                        },
                    });
                } else {
                    connect_routing.push(ConnectRoutingRule {
                        host_match: Some(host.clone()),
                        role_match: Some(BlueGreenRole::Source),
                        action: ConnectAction::SuspendUntilCorrespondingNodeFound,
                    });
                }
            }
        }

        if !ctx.green_topology_changed {
            // Green topology not yet updated — keep green endpoints on the substitute
            // path, which is what applies the guard and retries a refused connect.
            for (host, role) in &ctx.role_by_host {
                if *role != BlueGreenRole::Target {
                    continue;
                }
                connect_routing.push(ConnectRoutingRule {
                    host_match: Some(host.clone()),
                    role_match: Some(BlueGreenRole::Target),
                    action: ConnectAction::Substitute {
                        target_host: host.clone(),
                        // Gated on the green host itself here, since this rule is
                        // keyed on the green endpoint rather than its blue counterpart.
                        iam_hosts: self.green_iam_plan(host, rds_utils::is_rds_instance(host)),
                    },
                });
            }
        } else if !ctx.green_dns_removed {
            connect_routing.push(ConnectRoutingRule {
                host_match: None,
                role_match: Some(BlueGreenRole::Target),
                action: ConnectAction::Reject,
            });
        }

        (BlueGreenPhase::Post, connect_routing, Vec::new())
    }

    fn get_status_of_completed(&self, ctx: &RoutingContext) -> RoutingDecision {
        // Keeps the post fallback below time-bounded.
        if self.is_switchover_timer_expired() {
            return (BlueGreenPhase::Completed, Vec::new(), Vec::new());
        }

        // A reset clears the DNS flags, so without this a later completion report would
        // reinstall post routing with nothing left to end it.
        if !self.has_active_switchover_phases.load(Ordering::Acquire) {
            return (BlueGreenPhase::Completed, Vec::new(), Vec::new());
        }

        // Completion is reported but DNS is still propagating, so post routing stands.
        if !ctx.blue_dns_done || !ctx.green_dns_removed {
            return self.get_status_of_post(ctx);
        }

        (BlueGreenPhase::Completed, Vec::new(), Vec::new())
    }

    fn store_summary(
        &self,
        ctx: RoutingContext,
        connect_routing: Vec<ConnectRoutingRule>,
        execute_routing: Vec<ExecuteRoutingRule>,
    ) {
        // `send_replace`, not `send`. The provider is the source of truth for routing,
        // so the status has to be stored whether or not anyone is listening. `send`
        // discards the value and reports failure when the receiver count is zero, and
        // zero is the normal case here: readers only subscribe while a routing rule is
        // holding a call, and no rule can exist until a status has been published.
        //
        // Storing still wakes every reader blocked in `changed()`, so the value and
        // the notification cannot get out of step.
        let published_phase = ctx.phase;
        let _ = self.status_tx.send_replace(Some(BlueGreenSummaryStatus {
            phase: ctx.phase,
            role_by_host: ctx.role_by_host,
            corresponding_nodes: ctx.corresponding_nodes,
            connect_routing,
            execute_routing,
        }));

        // Timed against the phase actually published, not the raw one a monitor
        // reported. A deployment can report completion while DNS is still propagating,
        // in which case Post stays published — timing Completed from the raw phase would
        // place it in the summary before the DNS events that had to finish first.
        self.store_phase_time(published_phase.status_name());
    }

    /// The switchover timer bounds how long routing may hold traffic. It is
    /// evaluated both when a monitor reports and when a reader asks for status,
    /// so a monitor that stops delivering cannot leave routing installed for
    /// longer than the timeout.
    ///
    /// The caller must hold `process_status_lock`. Forcing completion rewrites
    /// `latest_phase` and republishes the status, which is the same state a monitor
    /// callback rewrites, so the two have to be serialized.
    fn enforce_switchover_timeout_locked(&self) {
        if !self.is_switchover_timer_expired() {
            return;
        }
        let phase = *self.latest_phase.lock();
        if matches!(
            phase,
            BlueGreenPhase::Preparation | BlueGreenPhase::Switchover | BlueGreenPhase::Post
        ) {
            self.force_completion_on_timeout();
        }
    }

    /// The same check for status readers, which hold no lock.
    ///
    /// Yields when a monitor callback is already processing. That callback
    /// evaluates the same expiry while building its status, so the timeout is still
    /// enforced, and skipping keeps a reader from interleaving its own phase and
    /// routing with the callback's.
    fn enforce_switchover_timeout(&self) {
        if !self.is_switchover_timer_expired() {
            return;
        }
        match self.process_status_lock.try_lock() {
            Ok(_guard) => self.enforce_switchover_timeout_locked(),
            Err(_) => log::trace!(
                "[bgd_id: '{}'] Switchover timeout expired while a status update is in flight; \
                 that update applies it",
                self.bgd_id
            ),
        }
    }

    fn start_switchover_timer(&self) {
        let mut deadline = self.switchover_deadline.lock();
        if deadline.is_none() {
            *deadline = Some(Instant::now() + self.switchover_timeout);
        }
    }

    fn is_switchover_timer_expired(&self) -> bool {
        match *self.switchover_deadline.lock() {
            Some(deadline) => Instant::now() > deadline,
            None => false,
        }
    }

    fn force_completion_on_timeout(&self) {
        log::warn!(
            "[bgd_id: '{}'] Blue/Green switchover timeout expired: forcing completion",
            self.bgd_id
        );
        let rollback = *self.rollback.lock();
        let timeout_phase = if rollback {
            BlueGreenPhase::Created
        } else {
            BlueGreenPhase::Completed
        };
        *self.latest_phase.lock() = timeout_phase;
        // `update_summary_status` publishes, and `store_summary` times the phase it
        // published, so no separate stamp is needed here.
        self.update_summary_status();
        self.update_monitors();
    }

    // Comprehensive hash of the interim status to detect changes
    fn compute_status_hash(status: &InterimBlueGreenStatus) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        status.phase.hash(&mut hasher);
        status.version.hash(&mut hasher);
        status.port.hash(&mut hasher);
        status.all_start_topology_ip_changed.hash(&mut hasher);
        status
            .all_start_topology_endpoints_removed
            .hash(&mut hasher);
        status.all_topology_changed.hash(&mut hasher);

        // Hash sorted hostnames (not just count)
        let sorted_hosts: BTreeSet<&String> = status.tracked_hostnames.iter().collect();
        for h in &sorted_hosts {
            h.hash(&mut hasher);
        }

        // Hash sorted baseline topology
        let sorted_baseline: BTreeSet<&String> = status.baseline_topology.iter().collect();
        for h in &sorted_baseline {
            h.hash(&mut hasher);
        }

        // Hash sorted current topology
        let sorted_current: BTreeSet<&String> = status.current_topology.iter().collect();
        for h in &sorted_current {
            h.hash(&mut hasher);
        }

        // Hash sorted baseline IP map
        let mut sorted_ips: Vec<(&String, &IpAddr)> = status.baseline_ip_map.iter().collect();
        sorted_ips.sort_by_key(|(k, _)| *k);
        for (host, ip) in &sorted_ips {
            host.hash(&mut hasher);
            ip.to_string().hash(&mut hasher);
        }

        // Hash sorted current IP map
        let mut sorted_current_ips: Vec<(&String, &Option<IpAddr>)> =
            status.current_ip_map.iter().collect();
        sorted_current_ips.sort_by_key(|(k, _)| *k);
        for (host, ip) in &sorted_current_ips {
            host.hash(&mut hasher);
            ip.map(|i| i.to_string()).hash(&mut hasher);
        }

        // Hash writer host
        status.writer_host.hash(&mut hasher);

        hasher.finish()
    }

    // Context hash includes provider-level state that may trigger reprocessing
    fn compute_context_hash(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();

        let latest_phase = *self.latest_phase.lock();
        latest_phase.hash(&mut hasher);

        let blue_dns = *self.blue_dns_update_completed.lock();
        let green_dns = *self.green_dns_removed.lock();
        let green_topo = *self.green_topology_changed.lock();
        let all_changed_name = self.all_green_nodes_changed_name.load(Ordering::Acquire);
        blue_dns.hash(&mut hasher);
        green_dns.hash(&mut hasher);
        green_topo.hash(&mut hasher);
        all_changed_name.hash(&mut hasher);

        let iam_connects_count = self.iam_host_successful_connects.lock().len();
        iam_connects_count.hash(&mut hasher);

        let corresponding_count = self.corresponding_nodes.lock().len();
        corresponding_count.hash(&mut hasher);

        hasher.finish()
    }

    fn store_phase_time(&self, event_name: &str) {
        let key = if *self.rollback.lock() {
            format!("{event_name} (rollback)")
        } else {
            event_name.to_string()
        };

        let mut phase_times = self.phase_times.lock();
        if phase_times.iter().any(|entry| entry.event == key) {
            return;
        }
        phase_times.push(PhaseTimeEntry {
            event: key,
            timestamp: Timestamp::now(),
            monotonic: Instant::now(),
        });
    }

    /// Whether `connect_host` has already authenticated under `iam_host`.
    ///
    /// Once a green node has been reached under its blue name, its own name is gone
    /// and is not worth trying again.
    fn has_authenticated_as(&self, connect_host: &str, iam_host: &str) -> bool {
        self.iam_host_successful_connects
            .lock()
            .get(&connect_host.to_lowercase())
            .is_some_and(|hosts| hosts.contains(&iam_host.to_lowercase()))
    }

    /// Token hosts for a green node: its own name first, then the blue name it is
    /// assuming. Once the blue name has authenticated, only that name is tried.
    ///
    /// `report` reflects whether the endpoint is a single instance; cluster-level
    /// endpoints have no per-node name to change and must stay out of the tally.
    fn green_iam_plan(&self, green_host: &str, report: bool) -> IamHostPlan {
        let blue_name = remove_green_instance_prefix(green_host);

        let mut candidates = if self.has_authenticated_as(green_host, &blue_name) {
            vec![blue_name]
        } else {
            vec![green_host.to_string(), blue_name]
        };
        // A host carrying no `-green-` infix derives to itself, which would otherwise
        // spend an attempt on a name already known to have failed.
        candidates.dedup();

        IamHostPlan {
            candidates,
            report_as: report.then(|| green_host.to_string()),
        }
    }

    /// Register a successful IAM host connection for green node name change tracking.
    /// Called by the plugin layer when a substitute connect succeeds.
    pub fn register_iam_host(&self, connect_host: &str, iam_host: &str) {
        let connect_lower = connect_host.to_lowercase();
        let iam_lower = iam_host.to_lowercase();

        let different_names = connect_lower != iam_lower;

        {
            let mut connects = self.iam_host_successful_connects.lock();
            connects
                .entry(connect_lower.clone())
                .or_default()
                .insert(iam_lower.clone());
        }

        if different_names {
            log::debug!(
                "[bgd_id: '{}'] Green node changed name: {connect_host} connected with IAM host {iam_host}",
                self.bgd_id
            );

            let all_changed = self
                .iam_host_successful_connects
                .lock()
                .iter()
                .filter(|(_, hosts)| !hosts.is_empty())
                .all(|(green_host, iam_hosts)| iam_hosts.iter().any(|h| h != green_host));

            if all_changed && !self.all_green_nodes_changed_name.load(Ordering::Acquire) {
                log::info!(
                    "[bgd_id: '{}'] All green nodes have changed their names",
                    self.bgd_id
                );
                self.all_green_nodes_changed_name
                    .store(true, Ordering::Release);
                self.store_phase_time("Green node certificates changed");
            }
        }
    }

    /// Log diagnostic context at debug/trace level on every status change.
    /// At debug level: brief one-liner with current phase.
    /// At trace level: full state dump with corresponding nodes, phase times,
    /// green node certificate change times, and flag states.
    fn log_current_context(&self) {
        let phase = *self.latest_phase.lock();

        if log::log_enabled!(log::Level::Trace) {
            // Full state dump at trace level
            let summary = self.status_tx.borrow();
            let summary_str = match summary.as_ref() {
                Some(s) => format!("{:?}", s.phase),
                None => "<null>".to_string(),
            };

            log::trace!(
                "[bgd_id: '{}'] Summary status: phase={}",
                self.bgd_id,
                summary_str
            );

            let corresponding = self.corresponding_nodes.lock();
            if !corresponding.is_empty() {
                let mut nodes_lines: Vec<String> = corresponding
                    .iter()
                    .map(|(blue, (_, green))| {
                        let green_str = green.as_deref().unwrap_or("<null>");
                        format!("   {} -> {}", blue, green_str)
                    })
                    .collect();
                nodes_lines.sort();
                log::trace!(
                    "[bgd_id: '{}'] Corresponding nodes:\n{}",
                    self.bgd_id,
                    nodes_lines.join("\n")
                );
            }

            let phase_times = self.phase_times.lock();
            if !phase_times.is_empty() {
                let times_lines: Vec<String> = phase_times
                    .iter()
                    .map(|entry| format!("   {} -> {}", entry.event, entry.timestamp))
                    .collect();
                log::trace!(
                    "[bgd_id: '{}'] Phase times:\n{}",
                    self.bgd_id,
                    times_lines.join("\n")
                );
            }

            let iam_connects = self.iam_host_successful_connects.lock();
            if !iam_connects.is_empty() {
                let cert_lines: Vec<String> = iam_connects
                    .iter()
                    .map(|(host, iam_hosts)| {
                        let hosts_str: Vec<&String> = iam_hosts.iter().collect();
                        format!("   {} -> {:?}", host, hosts_str)
                    })
                    .collect();
                log::trace!(
                    "[bgd_id: '{}'] Green node certificate change tracking:\n{}",
                    self.bgd_id,
                    cert_lines.join("\n")
                );
            }

            let blue_dns = *self.blue_dns_update_completed.lock();
            let green_dns = *self.green_dns_removed.lock();
            let green_topo = *self.green_topology_changed.lock();
            let all_changed_name = self.all_green_nodes_changed_name.load(Ordering::Acquire);
            log::trace!(
                "[bgd_id: '{}'] Flags: latestPhase={:?}, blueDnsUpdateCompleted={}, greenDnsRemoved={}, greenTopologyChanged={}, allGreenNodesChangedName={}",
                self.bgd_id,
                phase,
                blue_dns,
                green_dns,
                green_topo,
                all_changed_name
            );
        } else if log::log_enabled!(log::Level::Debug) {
            // Brief one-liner at debug level
            log::debug!("[bgd_id: '{}'] BG status: {:?}", self.bgd_id, phase);
        }
    }

    /// Emit a one-time INFO-level readiness event once both source and target topologies
    /// are available and the corresponding node map has been populated.
    fn log_green_topology_recognized(&self) {
        if self
            .green_topology_recognized_logged
            .load(Ordering::Acquire)
        {
            return;
        }

        let source = self.source_status.lock();
        let target = self.target_status.lock();

        let (source_status, target_status) = match (source.as_ref(), target.as_ref()) {
            (Some(s), Some(t)) => (s, t),
            _ => return,
        };

        let corresponding = self.corresponding_nodes.lock();

        let ready = !source_status.tracked_hostnames.is_empty()
            && !target_status.tracked_hostnames.is_empty()
            && !source_status.baseline_topology.is_empty()
            && !target_status.baseline_topology.is_empty()
            && !corresponding.is_empty();

        if !ready {
            return;
        }

        if self
            .green_topology_recognized_logged
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }

        let phase = *self.latest_phase.lock();
        let source_host_count = source_status.tracked_hostnames.len();
        let target_host_count = target_status.tracked_hostnames.len();
        let corresponding_count = corresponding
            .iter()
            .filter(|(_, (_, tgt))| tgt.is_some())
            .count();

        let mut mapping_lines: Vec<String> = corresponding
            .iter()
            .map(|(blue, (_, green))| {
                let green_str = green.as_deref().unwrap_or("<null>");
                format!("   {} -> {}", blue, green_str)
            })
            .collect();
        mapping_lines.sort();

        let ip_map = self.host_ip_addresses.lock();
        let mut ip_lines: Vec<String> = ip_map
            .iter()
            .map(|(host, ip)| {
                let ip_str = ip
                    .map(|i| i.to_string())
                    .unwrap_or_else(|| "<null>".to_string());
                format!("   {} -> {}", host, ip_str)
            })
            .collect();
        ip_lines.sort();

        let divider_len = 60usize;
        let divider = "-".repeat(divider_len);

        log::info!(
            "[bgd_id: '{}'] Blue/Green target topology recognized\n\
             {divider}\n\
             phase: {phase:?}\n\
             sourceHosts: {source_host_count}\n\
             targetHosts: {target_host_count}\n\
             correspondingNodes: {corresponding_count}\n\
             ready: true\n\
             {divider}\n\
             {}\n\
             {divider}\n\
             {}\n\
             {divider}",
            self.bgd_id,
            mapping_lines.join("\n"),
            ip_lines.join("\n"),
        );
    }

    /// Log a final switchover summary table showing all phase transitions with time offsets.
    fn log_switchover_final_summary(&self) {
        // Gated on the published phase so the table is emitted once, when the
        // deployment is genuinely finished, rather than on every update while DNS
        // propagation is still outstanding.
        let phase = self
            .status_tx
            .borrow()
            .as_ref()
            .map(|s| s.phase)
            .unwrap_or(BlueGreenPhase::NotCreated);
        let rollback = *self.rollback.lock();

        let switchover_completed = (!rollback && phase == BlueGreenPhase::Completed)
            || (rollback && phase == BlueGreenPhase::Created);

        if !switchover_completed || !self.has_active_switchover_phases.load(Ordering::Acquire) {
            return;
        }

        let phase_times = self.phase_times.lock();
        if phase_times.is_empty() {
            return;
        }

        // Use Switchover (IN_PROGRESS) as time-zero.
        // For rollback, use Preparation as time-zero.
        let time_zero_label = if rollback {
            BlueGreenPhase::Preparation.status_name()
        } else {
            BlueGreenPhase::Switchover.status_name()
        };
        let mut time_zero = phase_times
            .iter()
            .find(|entry| entry.event == time_zero_label)
            .map(|entry| entry.monotonic);

        if time_zero.is_none() && rollback {
            let rollback_label = format!("{time_zero_label} (rollback)");
            time_zero = phase_times
                .iter()
                .find(|entry| entry.event == rollback_label)
                .map(|entry| entry.monotonic);
        }

        let time_zero = time_zero.unwrap_or_else(|| {
            phase_times
                .first()
                .map(|entry| entry.monotonic)
                .unwrap_or_else(Instant::now)
        });

        let status_label = if rollback { "ROLLED BACK" } else { "COMPLETED" };
        let divider = "-".repeat(70);

        let mut lines = Vec::new();
        lines.push(format!(
            "[bgd_id: '{}'] Blue/Green Deployment Switchover {status_label}",
            self.bgd_id
        ));
        lines.push(divider.clone());
        lines.push(format!(
            "{:<28} {:>18}   {}",
            "timestamp", "time offset (ms)", "event"
        ));
        lines.push(divider.clone());

        for entry in phase_times.iter() {
            let offset_ms = if entry.monotonic >= time_zero {
                entry.monotonic.duration_since(time_zero).as_millis() as i128
            } else {
                -(time_zero.duration_since(entry.monotonic).as_millis() as i128)
            };
            lines.push(format!(
                "{:>28} {:>18} ms   {}",
                entry.timestamp.to_string(),
                offset_ms,
                entry.event
            ));
        }
        lines.push(divider);

        log::info!("{}", lines.join("\n"));
    }

    /// Resets the context for a switchover that rolled back. Its status information
    /// stays in place, so the wait for absence below can never end this one, and
    /// `reset_context` is the only thing that clears `rollback`.
    ///
    /// Safe to run at once, unlike the completion path: the deployment reports itself
    /// AVAILABLE, which parses to `Created`, so replacement monitors cannot read it
    /// back as an active phase. The caller must hold `process_status_lock`.
    fn reset_when_rolled_back_locked(&self) {
        let phase = self
            .status_tx
            .borrow()
            .as_ref()
            .map(|s| s.phase)
            .unwrap_or(BlueGreenPhase::NotCreated);

        if phase == BlueGreenPhase::Created
            && *self.rollback.lock()
            && self.has_active_switchover_phases.load(Ordering::Acquire)
        {
            log::info!(
                "[bgd_id: '{}'] Blue/Green switchover rolled back; resetting context",
                self.bgd_id
            );
            self.reset_context();
        }
    }

    /// Waits for the blue database to stop reporting a deployment before resetting.
    /// Resetting the moment a switchover completes leaves its status information in
    /// place for replacement monitors to read back as an active phase. The same wait
    /// covers a deployment that is discarded before it ever starts a switchover.
    ///
    /// `NotCreated` is the authoritative absence signal; a monitor that has lost
    /// contact reports `Unknown` instead.
    ///
    /// Runs on every callback, including the unchanged-status path, because the grace
    /// period is elapsed time. The caller must hold `process_status_lock`.
    fn reset_when_deployment_removed_locked(&self) {
        let phase = self
            .status_tx
            .borrow()
            .as_ref()
            .map(|s| s.phase)
            .unwrap_or(BlueGreenPhase::NotCreated);
        let rollback = *self.rollback.lock();
        let has_active = self.has_active_switchover_phases.load(Ordering::Acquire);

        // Either a switchover completed, or one that never started was discarded.
        let deployment_ended = match phase {
            BlueGreenPhase::Completed => has_active && !rollback,
            BlueGreenPhase::Created => !has_active,
            _ => false,
        };

        if !deployment_ended || !self.source_deployment_seen.load(Ordering::Acquire) {
            return;
        }

        let absent = self
            .source_status
            .lock()
            .as_ref()
            .is_some_and(|s| s.phase == BlueGreenPhase::NotCreated);

        if !absent {
            *self.deployment_absent_since.lock() = None;
            return;
        }

        // The guard is released before `reset_context`, which locks the same fields.
        let elapsed = {
            let mut since = self.deployment_absent_since.lock();
            match *since {
                None => {
                    *since = Some(Instant::now());
                    log::info!(
                        "[bgd_id: '{}'] Blue/Green deployment no longer reported; resetting in {}ms if it stays absent",
                        self.bgd_id,
                        self.deployment_removed_grace.as_millis()
                    );
                    Duration::ZERO
                }
                Some(start) => start.elapsed(),
            }
        };

        if elapsed >= self.deployment_removed_grace {
            log::info!(
                "[bgd_id: '{}'] Blue/Green deployment removed; resetting context",
                self.bgd_id
            );
            self.reset_context();
        }
    }

    // Reset all state and stop monitors for the next deployment cycle
    fn reset_context(&self) {
        *self.source_status.lock() = None;
        *self.target_status.lock() = None;
        *self.latest_phase.lock() = BlueGreenPhase::NotCreated;
        *self.rollback.lock() = false;
        *self.blue_dns_update_completed.lock() = false;
        *self.green_dns_removed.lock() = false;
        *self.green_topology_changed.lock() = false;
        self.all_green_nodes_changed_name
            .store(false, Ordering::Release);
        self.role_by_host.lock().clear();
        self.corresponding_nodes.lock().clear();
        self.host_ip_addresses.lock().clear();
        self.iam_host_successful_connects.lock().clear();
        // send_replace for the same reason as in `store_summary`: clearing the status
        // must take effect even when nothing is subscribed.
        let _ = self.status_tx.send_replace(None);
        *self.switchover_deadline.lock() = None;
        *self.last_source_hash.lock() = 0;
        *self.last_target_hash.lock() = 0;
        *self.last_context_hash.lock() = 0;
        self.phase_times.lock().clear();
        self.has_active_switchover_phases
            .store(false, Ordering::Release);
        *self.deployment_absent_since.lock() = None;
        self.source_deployment_seen.store(false, Ordering::Release);
        self.green_topology_recognized_logged
            .store(false, Ordering::Release);

        // Signal that the owning provider should reinitialize monitors
        self.needs_reinit.store(true, Ordering::Release);

        // `switchover_epoch` and `stale_blue_hosts` are intentionally preserved.
        // Connections opened before this deployment may not be used until long
        // after it completes, and they can only be recognized as stale by
        // comparing against state that outlives the reset. Only the pending flag
        // is dropped, since an unapplied marking can no longer be resolved once
        // the deployment is over.
        self.stale_marking_pending.store(false, Ordering::Release);

        // Stop monitors via the Weak references
        // First cancel synchronously to guarantee no further prepare_status callbacks,
        // then spawn async stop for resource cleanup (connection close, task join).
        if let Some(ref weak) = *self.source_monitor.lock()
            && let Some(m) = weak.upgrade()
        {
            m.cancel();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move { m.stop().await });
            }
        }
        if let Some(ref weak) = *self.target_monitor.lock()
            && let Some(m) = weak.upgrade()
        {
            m.cancel();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move { m.stop().await });
            }
        }
        *self.source_monitor.lock() = None;
        *self.target_monitor.lock() = None;

        log::info!(
            "[bgd_id: '{}'] Blue/Green context reset: ready for next deployment",
            self.bgd_id
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;
    use std::net::Ipv4Addr;

    // ─── Monitoring timeouts ─────────────────────────────────────────────────

    fn props_with(entries: &[(&str, &str)]) -> Properties {
        let mut props = Properties::new();
        for (k, v) in entries {
            props.set(*k, *v);
        }
        props
    }

    #[rstest]
    #[case::connect_default(&[], "connect_timeout", "10000")]
    #[case::socket_default(&[], "socket_timeout", "10000")]
    #[case::connect_explicit(&[("connect_timeout", "2000")], "connect_timeout", "2000")]
    #[case::socket_explicit(&[("socket_timeout", "3000")], "socket_timeout", "3000")]
    #[case::socket_prefixed(
        &[("socket_timeout", "3000"), ("blue_green_monitoring_socket_timeout", "4000")],
        "socket_timeout",
        "4000"
    )]
    fn test_build_monitoring_properties_timeouts(
        #[case] entries: &[(&str, &str)],
        #[case] key: &str,
        #[case] expected: &str,
    ) {
        let monitoring = build_monitoring_properties(&props_with(entries));
        assert_eq!(monitoring.get(key), Some(expected));
    }

    #[rstest]
    #[case::default(&[], Duration::from_secs(10))]
    #[case::explicit(&[("socket_timeout", "2500")], Duration::from_millis(2500))]
    #[case::zero_falls_back(&[("socket_timeout", "0")], Duration::from_secs(10))]
    fn test_resolve_socket_timeout(#[case] entries: &[(&str, &str)], #[case] expected: Duration) {
        assert_eq!(resolve_socket_timeout(&props_with(entries)), expected);
    }

    // ─── Fixtures ────────────────────────────────────────────────────────────

    fn ip(last: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, last))
    }

    /// A `ProviderState` with no monitors attached.
    ///
    /// The monitor handles stay `None`, which makes `update_monitors` a no-op over an
    /// empty list — the state machine and the routing builders are what these tests
    /// exercise, and neither depends on a live monitor.
    fn state_with_timeout(switchover_timeout: Duration) -> Arc<ProviderState> {
        state_with_timeouts(
            switchover_timeout,
            Duration::from_millis(DEFAULT_DEPLOYMENT_REMOVED_GRACE_MS),
        )
    }

    fn state_with_removal_grace(deployment_removed_grace: Duration) -> Arc<ProviderState> {
        state_with_timeouts(Duration::from_secs(180), deployment_removed_grace)
    }

    fn state_with_timeouts(
        switchover_timeout: Duration,
        deployment_removed_grace: Duration,
    ) -> Arc<ProviderState> {
        Arc::new(ProviderState {
            bgd_id: "1".to_string(),
            source_status: Mutex::new(None),
            target_status: Mutex::new(None),
            latest_phase: Mutex::new(BlueGreenPhase::NotCreated),
            rollback: Mutex::new(false),
            blue_dns_update_completed: Mutex::new(false),
            green_dns_removed: Mutex::new(false),
            green_topology_changed: Mutex::new(false),
            all_green_nodes_changed_name: AtomicBool::new(false),
            role_by_host: Mutex::new(HashMap::new()),
            corresponding_nodes: Mutex::new(HashMap::new()),
            host_ip_addresses: Mutex::new(HashMap::new()),
            status_tx: watch::Sender::new(None),
            iam_host_successful_connects: Mutex::new(HashMap::new()),
            switchover_timeout,
            switchover_deadline: Mutex::new(None),
            last_source_hash: Mutex::new(0),
            last_target_hash: Mutex::new(0),
            last_context_hash: Mutex::new(0),
            source_monitor: Mutex::new(None),
            target_monitor: Mutex::new(None),
            process_status_lock: tokio::sync::Mutex::new(()),
            phase_times: Mutex::new(Vec::new()),
            has_active_switchover_phases: AtomicBool::new(false),
            deployment_absent_since: Mutex::new(None),
            deployment_removed_grace,
            source_deployment_seen: AtomicBool::new(false),
            green_topology_recognized_logged: AtomicBool::new(false),
            needs_reinit: AtomicBool::new(false),
            switchover_epoch: AtomicU64::new(0),
            stale_blue_hosts: Mutex::new(HashSet::new()),
            stale_marking_pending: AtomicBool::new(false),
            drop_blue_connections_enabled: true,
            core_services: Arc::new(CoreServicesContainer::new()),
        })
    }

    fn state() -> Arc<ProviderState> {
        state_with_timeout(Duration::from_secs(180))
    }

    fn interim(phase: BlueGreenPhase) -> InterimBlueGreenStatus {
        InterimBlueGreenStatus {
            phase,
            version: "1.0".to_string(),
            port: 5432,
            baseline_topology: HashSet::new(),
            current_topology: HashSet::new(),
            baseline_ip_map: HashMap::new(),
            current_ip_map: HashMap::new(),
            tracked_hostnames: HashSet::new(),
            all_start_topology_ip_changed: false,
            all_start_topology_endpoints_removed: false,
            all_topology_changed: false,
            writer_host: None,
        }
    }

    fn hosts(names: &[&str]) -> HashSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    fn published_phase(state: &ProviderState) -> Option<BlueGreenPhase> {
        state.status_tx.borrow().as_ref().map(|s| s.phase)
    }

    // ─── Publishing ──────────────────────────────────────────────────────────

    // The provider is the source of truth for routing, so a status must be stored even
    // when nothing is subscribed. `watch::Sender::send` discards the value and reports
    // failure at zero receivers, and zero is the normal case: readers only subscribe
    // while a routing rule is holding a call, and no rule exists until a status has
    // been published. Publishing through `send` therefore never took effect at all.
    #[test]
    fn published_status_is_visible_with_no_subscribers() {
        let state = state();
        *state.latest_phase.lock() = BlueGreenPhase::Created;

        state.update_summary_status();

        assert_eq!(
            published_phase(&state),
            Some(BlueGreenPhase::Created),
            "status must be stored even though nothing has subscribed"
        );
    }

    #[tokio::test]
    async fn published_status_wakes_a_subscriber() {
        let state = state();
        let mut rx = state.status_tx.subscribe();
        assert!(rx.borrow_and_update().is_none());

        *state.latest_phase.lock() = BlueGreenPhase::Switchover;
        state.update_summary_status();

        rx.changed().await.expect("sender is alive");
        assert_eq!(
            rx.borrow().as_ref().map(|s| s.phase),
            Some(BlueGreenPhase::Switchover)
        );
    }

    #[test]
    fn every_phase_publishes_a_status() {
        for phase in [
            BlueGreenPhase::Unknown,
            BlueGreenPhase::NotCreated,
            BlueGreenPhase::Created,
            BlueGreenPhase::Preparation,
            BlueGreenPhase::Switchover,
            BlueGreenPhase::Post,
            BlueGreenPhase::Completed,
        ] {
            let state = state();
            *state.latest_phase.lock() = phase;
            state.update_summary_status();
            assert!(
                state.status_tx.borrow().is_some(),
                "phase {phase:?} published nothing"
            );
        }
    }

    // Unknown is an absence of information, not a phase consumers should act on, so it
    // is published as NotCreated.
    #[test]
    fn unknown_is_published_as_not_created() {
        let state = state();
        *state.latest_phase.lock() = BlueGreenPhase::Unknown;
        state.update_summary_status();
        assert_eq!(published_phase(&state), Some(BlueGreenPhase::NotCreated));
    }

    // ─── update_phase ────────────────────────────────────────────────────────

    #[test]
    fn phase_advances_forward() {
        let state = state();
        state.update_phase(BlueGreenRole::Source, BlueGreenPhase::Created);
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Created);
        state.update_phase(BlueGreenRole::Source, BlueGreenPhase::Preparation);
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Preparation);
    }

    #[test]
    fn phase_does_not_move_backward_without_rollback() {
        let state = state();
        *state.latest_phase.lock() = BlueGreenPhase::Post;
        state.update_phase(BlueGreenRole::Source, BlueGreenPhase::Created);
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Post);
        assert!(!*state.rollback.lock());
    }

    #[test]
    fn unknown_phase_is_ignored() {
        let state = state();
        *state.latest_phase.lock() = BlueGreenPhase::Post;
        state.update_phase(BlueGreenRole::Target, BlueGreenPhase::Unknown);
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Post);
        assert!(!*state.rollback.lock());
    }

    // A deployment that rolls back reports itself as AVAILABLE, which parses to Created.
    #[test]
    fn target_regression_to_created_is_a_rollback() {
        let state = state();
        *state.latest_phase.lock() = BlueGreenPhase::Post;
        *state.target_status.lock() = Some(interim(BlueGreenPhase::Post));

        state.update_phase(BlueGreenRole::Target, BlueGreenPhase::Created);

        assert!(*state.rollback.lock());
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Created);
    }

    // NotCreated is never a reported state: it only arises when the status is absent,
    // which is the expected end state once a switchover finishes and the deployment's
    // metadata is dropped. Reading it as a rollback drags the phase out of the active
    // range, which then suppresses the switchover timer and completion handling.
    #[test]
    fn target_regression_to_not_created_is_not_a_rollback() {
        let state = state();
        *state.latest_phase.lock() = BlueGreenPhase::Post;
        *state.target_status.lock() = Some(interim(BlueGreenPhase::Post));

        state.update_phase(BlueGreenRole::Target, BlueGreenPhase::NotCreated);

        assert!(!*state.rollback.lock(), "absence is not a rollback");
        assert_eq!(
            *state.latest_phase.lock(),
            BlueGreenPhase::Post,
            "phase must stay in the active range so the switchover timer still applies"
        );
    }

    // Rollback is judged from the target only; the source lags behind during switchover.
    #[test]
    fn source_regression_is_never_a_rollback() {
        let state = state();
        *state.latest_phase.lock() = BlueGreenPhase::Post;
        *state.source_status.lock() = Some(interim(BlueGreenPhase::Post));

        state.update_phase(BlueGreenRole::Source, BlueGreenPhase::Created);

        assert!(!*state.rollback.lock());
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Post);
    }

    #[test]
    fn completed_phase_is_not_rolled_back() {
        let state = state();
        *state.latest_phase.lock() = BlueGreenPhase::Completed;
        *state.target_status.lock() = Some(interim(BlueGreenPhase::Completed));

        state.update_phase(BlueGreenRole::Target, BlueGreenPhase::Created);

        assert!(!*state.rollback.lock());
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Completed);
    }

    #[test]
    fn rollback_clears_blue_connection_staleness() {
        let state = state();
        state.stale_marking_pending.store(true, Ordering::Release);
        *state.stale_blue_hosts.lock() = hosts(&["blue.example.com"]);
        *state.latest_phase.lock() = BlueGreenPhase::Post;
        *state.target_status.lock() = Some(interim(BlueGreenPhase::Post));

        state.update_phase(BlueGreenRole::Target, BlueGreenPhase::Created);

        assert!(state.stale_blue_hosts.lock().is_empty());
        assert!(!state.stale_marking_pending.load(Ordering::Acquire));
    }

    // ─── DNS flags ───────────────────────────────────────────────────────────

    #[test]
    fn source_ip_change_sets_blue_dns_completed() {
        let state = state();
        let mut status = interim(BlueGreenPhase::Post);
        status.all_start_topology_ip_changed = true;

        state.update_dns_flags(BlueGreenRole::Source, &status);

        assert!(*state.blue_dns_update_completed.lock());
        assert!(!*state.green_dns_removed.lock());
    }

    #[test]
    fn target_endpoint_removal_sets_green_dns_removed() {
        let state = state();
        let mut status = interim(BlueGreenPhase::Post);
        status.all_start_topology_endpoints_removed = true;

        state.update_dns_flags(BlueGreenRole::Target, &status);

        assert!(*state.green_dns_removed.lock());
        assert!(!*state.blue_dns_update_completed.lock());
    }

    #[test]
    fn target_topology_change_sets_green_topology_changed() {
        let state = state();
        let mut status = interim(BlueGreenPhase::Post);
        status.all_topology_changed = true;

        state.update_dns_flags(BlueGreenRole::Target, &status);

        assert!(*state.green_topology_changed.lock());
    }

    // The source's own flags must not be attributed to the green side, or the summary
    // reports DNS progress that has not happened.
    #[test]
    fn source_does_not_set_green_flags() {
        let state = state();
        let mut status = interim(BlueGreenPhase::Post);
        status.all_start_topology_endpoints_removed = true;
        status.all_topology_changed = true;

        state.update_dns_flags(BlueGreenRole::Source, &status);

        assert!(!*state.green_dns_removed.lock());
        assert!(!*state.green_topology_changed.lock());
    }

    // ─── role_by_host ────────────────────────────────────────────────────────

    #[test]
    fn role_by_host_is_lowercased_and_accumulates_both_roles() {
        let state = state();
        let mut src = interim(BlueGreenPhase::Created);
        src.tracked_hostnames = hosts(&["BLUE.example.com"]);
        let mut tgt = interim(BlueGreenPhase::Created);
        tgt.tracked_hostnames = hosts(&["Green.example.com"]);

        state.update_role_by_host(BlueGreenRole::Source, &src);
        state.update_role_by_host(BlueGreenRole::Target, &tgt);

        let map = state.role_by_host.lock();
        assert_eq!(map.get("blue.example.com"), Some(&BlueGreenRole::Source));
        assert_eq!(map.get("green.example.com"), Some(&BlueGreenRole::Target));
    }

    // ─── corresponding_nodes ─────────────────────────────────────────────────

    const BLUE_CLUSTER: &str = "cl-pg.cluster-cx422ywmsto6.us-east-2.rds.amazonaws.com";
    const BLUE_READER: &str = "cl-pg.cluster-ro-cx422ywmsto6.us-east-2.rds.amazonaws.com";
    const GREEN_CLUSTER: &str =
        "cl-pg-green-qx70wm.cluster-cx422ywmsto6.us-east-2.rds.amazonaws.com";
    const GREEN_READER: &str =
        "cl-pg-green-qx70wm.cluster-ro-cx422ywmsto6.us-east-2.rds.amazonaws.com";
    const BLUE_WRITER_INST: &str = "cl-pg-instance-1.cx422ywmsto6.us-east-2.rds.amazonaws.com";
    const BLUE_READER_INST: &str = "cl-pg-instance-2.cx422ywmsto6.us-east-2.rds.amazonaws.com";
    const GREEN_WRITER_INST: &str =
        "cl-pg-instance-1-green-rlwhif.cx422ywmsto6.us-east-2.rds.amazonaws.com";
    const GREEN_READER_INST: &str =
        "cl-pg-instance-2-green-rlwhif.cx422ywmsto6.us-east-2.rds.amazonaws.com";

    fn set_statuses(
        state: &ProviderState,
        source: InterimBlueGreenStatus,
        target: InterimBlueGreenStatus,
    ) {
        *state.source_status.lock() = Some(source);
        *state.target_status.lock() = Some(target);
    }

    #[test]
    fn corresponding_nodes_cleared_when_a_side_is_missing() {
        let state = state();
        state
            .corresponding_nodes
            .lock()
            .insert("stale".to_string(), ("stale".to_string(), None));

        state.update_corresponding_nodes();

        assert!(state.corresponding_nodes.lock().is_empty());
    }

    #[test]
    fn corresponding_nodes_pairs_cluster_endpoints() {
        let state = state();
        let mut src = interim(BlueGreenPhase::Created);
        src.tracked_hostnames = hosts(&[BLUE_CLUSTER, BLUE_READER]);
        let mut tgt = interim(BlueGreenPhase::Created);
        tgt.tracked_hostnames = hosts(&[GREEN_CLUSTER, GREEN_READER]);
        set_statuses(&state, src, tgt);

        state.update_corresponding_nodes();

        let nodes = state.corresponding_nodes.lock();
        assert_eq!(
            nodes.get(BLUE_CLUSTER).and_then(|(_, g)| g.clone()),
            Some(GREEN_CLUSTER.to_string())
        );
        assert_eq!(
            nodes.get(BLUE_READER).and_then(|(_, g)| g.clone()),
            Some(GREEN_READER.to_string())
        );
    }

    #[test]
    fn corresponding_nodes_maps_writer_to_writer_and_reader_to_reader() {
        let state = state();
        let mut src = interim(BlueGreenPhase::Created);
        src.tracked_hostnames = hosts(&[BLUE_CLUSTER]);
        src.baseline_topology = hosts(&[BLUE_WRITER_INST, BLUE_READER_INST]);
        src.writer_host = Some(BLUE_WRITER_INST.to_string());
        let mut tgt = interim(BlueGreenPhase::Created);
        tgt.tracked_hostnames = hosts(&[GREEN_CLUSTER]);
        tgt.baseline_topology = hosts(&[GREEN_WRITER_INST, GREEN_READER_INST]);
        tgt.writer_host = Some(GREEN_WRITER_INST.to_string());
        set_statuses(&state, src, tgt);

        state.update_corresponding_nodes();

        let nodes = state.corresponding_nodes.lock();
        assert_eq!(
            nodes.get(BLUE_WRITER_INST).and_then(|(_, g)| g.clone()),
            Some(GREEN_WRITER_INST.to_string())
        );
        assert_eq!(
            nodes.get(BLUE_READER_INST).and_then(|(_, g)| g.clone()),
            Some(GREEN_READER_INST.to_string())
        );
    }

    // With no green readers every blue reader has to fall back to the green writer,
    // otherwise those hosts have no substitute and connects to them suspend.
    #[test]
    fn blue_readers_fall_back_to_green_writer() {
        let state = state();
        let mut src = interim(BlueGreenPhase::Created);
        src.tracked_hostnames = hosts(&[BLUE_CLUSTER]);
        src.baseline_topology = hosts(&[BLUE_WRITER_INST, BLUE_READER_INST]);
        src.writer_host = Some(BLUE_WRITER_INST.to_string());
        let mut tgt = interim(BlueGreenPhase::Created);
        tgt.tracked_hostnames = hosts(&[GREEN_CLUSTER]);
        tgt.baseline_topology = hosts(&[GREEN_WRITER_INST]);
        tgt.writer_host = Some(GREEN_WRITER_INST.to_string());
        set_statuses(&state, src, tgt);

        state.update_corresponding_nodes();

        let nodes = state.corresponding_nodes.lock();
        assert_eq!(
            nodes.get(BLUE_READER_INST).and_then(|(_, g)| g.clone()),
            Some(GREEN_WRITER_INST.to_string())
        );
    }

    // Instance mapping can only locate a writer that the baseline actually contains.
    // `baseline_topology` is a set of names carrying no roles, so the writer is named
    // separately — and that name has to describe the same snapshot. During POST the
    // green nodes take over the blue names, so a writer name refreshed from live
    // topology names a host the frozen baseline has never seen, and the green writer
    // becomes unlocatable. The blue writer is then left with no counterpart, which sends
    // connects to it down the suspend path until they time out.
    //
    // The monitor upholds this by capturing the writer name on the same condition as the
    // baseline; this pins the precondition that makes it necessary.
    #[test]
    fn instance_mapping_needs_a_writer_name_from_within_the_baseline() {
        let state = state();
        let mut src = interim(BlueGreenPhase::Created);
        src.tracked_hostnames = hosts(&[BLUE_CLUSTER]);
        src.baseline_topology = hosts(&[BLUE_WRITER_INST, BLUE_READER_INST]);
        src.writer_host = Some(BLUE_WRITER_INST.to_string());

        let mut tgt = interim(BlueGreenPhase::Created);
        tgt.tracked_hostnames = hosts(&[GREEN_CLUSTER]);
        tgt.baseline_topology = hosts(&[GREEN_WRITER_INST, GREEN_READER_INST]);
        // A name from outside the baseline, as a live refresh would produce during POST.
        tgt.writer_host = Some(BLUE_WRITER_INST.to_string());
        set_statuses(&state, src, tgt);

        state.update_corresponding_nodes();

        assert!(
            state
                .corresponding_nodes
                .lock()
                .get(BLUE_WRITER_INST)
                .is_some_and(|(_, green)| green.is_none()),
            "a writer name outside the baseline cannot locate the green writer"
        );
    }

    // ─── Routing builders ────────────────────────────────────────────────────

    fn ctx(phase: BlueGreenPhase) -> RoutingContext {
        RoutingContext {
            phase,
            blue_dns_done: false,
            green_dns_removed: false,
            green_topology_changed: false,
            all_green_nodes_changed_name: false,
            role_by_host: HashMap::new(),
            corresponding_nodes: HashMap::new(),
            host_ip_addresses: HashMap::new(),
        }
    }

    fn blue_green_ctx(phase: BlueGreenPhase) -> RoutingContext {
        let mut c = ctx(phase);
        c.role_by_host
            .insert(BLUE_CLUSTER.to_string(), BlueGreenRole::Source);
        c.role_by_host
            .insert(GREEN_CLUSTER.to_string(), BlueGreenRole::Target);
        c.corresponding_nodes.insert(
            BLUE_CLUSTER.to_string(),
            (BLUE_CLUSTER.to_string(), Some(GREEN_CLUSTER.to_string())),
        );
        c.host_ip_addresses
            .insert(BLUE_CLUSTER.to_string(), Some(ip(1)));
        c.host_ip_addresses
            .insert(GREEN_CLUSTER.to_string(), Some(ip(2)));
        c
    }

    // Nothing is renamed yet, so a blue host needs no redirection and the initial
    // connection plugin is left to select a host as configured.
    #[test]
    fn preparation_installs_no_routing() {
        let state = state();

        let (phase, connect, execute) =
            state.get_status_of_preparation(&blue_green_ctx(BlueGreenPhase::Preparation));

        assert_eq!(phase, BlueGreenPhase::Preparation);
        assert!(connect.is_empty());
        assert!(execute.is_empty());
    }

    #[test]
    fn created_installs_no_routing() {
        let state = state();
        let (phase, connect, execute) = state.get_status_of_created(&ctx(BlueGreenPhase::Created));
        assert_eq!(phase, BlueGreenPhase::Created);
        assert!(connect.is_empty());
        assert!(execute.is_empty());
    }

    #[test]
    fn in_progress_suspends_both_roles_and_known_ips() {
        let state = state();
        let (phase, connect, execute) =
            state.get_status_of_in_progress(&blue_green_ctx(BlueGreenPhase::Switchover));

        assert_eq!(phase, BlueGreenPhase::Switchover);

        for role in [BlueGreenRole::Source, BlueGreenRole::Target] {
            assert!(
                connect.iter().any(|r| r.host_match.is_none()
                    && r.role_match == Some(role)
                    && r.action == ConnectAction::Suspend),
                "no role-wide connect suspend for {role:?}"
            );
            assert!(
                execute.iter().any(|r| r.host_match.is_none()
                    && r.role_match == Some(role)
                    && r.action == ExecuteAction::Suspend),
                "no role-wide execute suspend for {role:?}"
            );
        }

        // A caller addressing a node by literal IP has no hostname for the role map to
        // key on, so those rules carry no role.
        for addr in [ip(1), ip(2)] {
            let s = addr.to_string();
            assert!(
                connect
                    .iter()
                    .any(|r| r.host_match.as_deref() == Some(&s) && r.role_match.is_none()),
                "no connect suspend for IP {s}"
            );
            assert!(
                execute
                    .iter()
                    .any(|r| r.host_match.as_deref() == Some(&s) && r.role_match.is_none()),
                "no execute suspend for IP {s}"
            );
        }
    }

    #[test]
    fn in_progress_deduplicates_repeated_ips() {
        let state = state();
        let mut c = blue_green_ctx(BlueGreenPhase::Switchover);
        c.host_ip_addresses
            .insert("another.host".to_string(), Some(ip(1)));

        let (_, connect, _) = state.get_status_of_in_progress(&c);

        let matches = connect
            .iter()
            .filter(|r| r.host_match.as_deref() == Some(&ip(1).to_string()))
            .count();
        assert_eq!(matches, 1, "the same IP must not produce two rules");
    }

    #[test]
    fn post_routes_blue_to_the_green_node_name() {
        let state = state();
        let (phase, connect, execute) =
            state.get_status_of_post(&blue_green_ctx(BlueGreenPhase::Post));

        assert_eq!(phase, BlueGreenPhase::Post);
        assert!(execute.is_empty(), "post holds no execute calls");

        let blue = connect
            .iter()
            .find(|r| {
                r.host_match.as_deref() == Some(BLUE_CLUSTER)
                    && r.role_match == Some(BlueGreenRole::Source)
            })
            .expect("blue substitute rule");
        assert_eq!(
            blue.action,
            ConnectAction::Substitute {
                target_host: GREEN_CLUSTER.to_string(),
                iam_hosts: IamHostPlan {
                    // Both names are tried, and the cluster endpoint is not an
                    // instance, so a success here reports nothing.
                    candidates: vec![
                        GREEN_CLUSTER.to_string(),
                        remove_green_instance_prefix(GREEN_CLUSTER),
                    ],
                    report_as: None,
                },
            }
        );
    }

    // ─── IAM host plans ──────────────────────────────────────────────────────

    /// A POST context keyed on instance endpoints rather than cluster endpoints, so the
    /// `is_rds_instance` gate on reporting holds.
    fn instance_post_ctx() -> RoutingContext {
        let mut c = ctx(BlueGreenPhase::Post);
        c.role_by_host
            .insert(BLUE_WRITER_INST.to_string(), BlueGreenRole::Source);
        c.role_by_host
            .insert(GREEN_WRITER_INST.to_string(), BlueGreenRole::Target);
        c.corresponding_nodes.insert(
            BLUE_WRITER_INST.to_string(),
            (
                BLUE_WRITER_INST.to_string(),
                Some(GREEN_WRITER_INST.to_string()),
            ),
        );
        c.host_ip_addresses
            .insert(BLUE_WRITER_INST.to_string(), Some(ip(3)));
        c.host_ip_addresses
            .insert(GREEN_WRITER_INST.to_string(), Some(ip(4)));
        c
    }

    fn substitute_plan(
        rules: &[ConnectRoutingRule],
        host: &str,
        role: BlueGreenRole,
    ) -> IamHostPlan {
        let rule = rules
            .iter()
            .find(|r| r.host_match.as_deref() == Some(host) && r.role_match == Some(role))
            .unwrap_or_else(|| panic!("no rule for {host} as {role:?}"));
        match &rule.action {
            ConnectAction::Substitute { iam_hosts, .. } => iam_hosts.clone(),
            other => panic!("expected a substitute rule for {host}, got {other:?}"),
        }
    }

    #[test]
    fn green_plan_tries_the_green_name_then_the_blue_name() {
        let state = state();

        let plan = state.green_iam_plan(GREEN_WRITER_INST, false);

        assert_eq!(
            plan.candidates,
            vec![GREEN_WRITER_INST.to_string(), BLUE_WRITER_INST.to_string()]
        );
        assert_eq!(plan.report_as, None);
    }

    // Once the node has answered to its blue name, its own name is gone and retrying it
    // would only spend an attempt on a name known to be unusable.
    #[test]
    fn green_plan_drops_the_green_name_once_the_blue_name_has_authenticated() {
        let state = state();
        state.register_iam_host(GREEN_WRITER_INST, BLUE_WRITER_INST);

        let plan = state.green_iam_plan(GREEN_WRITER_INST, true);

        assert_eq!(plan.candidates, vec![BLUE_WRITER_INST.to_string()]);
        assert_eq!(plan.report_as, Some(GREEN_WRITER_INST.to_string()));
    }

    // A host carrying no `-green-` infix derives to itself, and the same name twice
    // would spend a second attempt on a name that has already failed.
    #[test]
    fn green_plan_does_not_repeat_a_host_with_no_green_infix() {
        let state = state();

        let plan = state.green_iam_plan(BLUE_WRITER_INST, false);

        assert_eq!(plan.candidates, vec![BLUE_WRITER_INST.to_string()]);
    }

    #[test]
    fn post_reports_the_blue_to_green_win_for_an_instance_blue_host() {
        let state = state();

        let (_, connect, _) = state.get_status_of_post(&instance_post_ctx());

        let plan = substitute_plan(&connect, BLUE_WRITER_INST, BlueGreenRole::Source);
        assert_eq!(plan.report_as, Some(GREEN_WRITER_INST.to_string()));
    }

    #[test]
    fn post_reports_the_green_to_ip_win_for_an_instance_green_host() {
        let state = state();

        let (_, connect, _) = state.get_status_of_post(&instance_post_ctx());

        let plan = substitute_plan(&connect, GREEN_WRITER_INST, BlueGreenRole::Target);
        assert_eq!(plan.report_as, Some(GREEN_WRITER_INST.to_string()));
    }

    // A cluster endpoint has no single node name to change, so a success there must
    // stay out of the per-node tally on both POST rules.
    #[test]
    fn post_reports_nothing_for_cluster_endpoints() {
        let state = state();

        let (_, connect, _) = state.get_status_of_post(&blue_green_ctx(BlueGreenPhase::Post));

        assert_eq!(
            substitute_plan(&connect, BLUE_CLUSTER, BlueGreenRole::Source).report_as,
            None
        );
        assert_eq!(
            substitute_plan(&connect, GREEN_CLUSTER, BlueGreenRole::Target).report_as,
            None
        );
    }

    // Without a green counterpart there is nowhere to send the call, so it waits rather
    // than connecting to a cluster that is no longer serving traffic.
    #[test]
    fn post_suspends_blue_when_no_corresponding_node_is_known() {
        let state = state();
        let mut c = blue_green_ctx(BlueGreenPhase::Post);
        c.corresponding_nodes
            .insert(BLUE_CLUSTER.to_string(), (BLUE_CLUSTER.to_string(), None));

        let (_, connect, _) = state.get_status_of_post(&c);

        let blue = connect
            .iter()
            .find(|r| r.host_match.as_deref() == Some(BLUE_CLUSTER))
            .expect("blue rule");
        assert_eq!(
            blue.action,
            ConnectAction::SuspendUntilCorrespondingNodeFound
        );
    }

    #[test]
    fn post_rejects_green_once_topology_changed_but_dns_remains() {
        let state = state();
        let mut c = blue_green_ctx(BlueGreenPhase::Post);
        c.green_topology_changed = true;
        c.green_dns_removed = false;

        let (_, connect, _) = state.get_status_of_post(&c);

        assert!(
            connect.iter().any(|r| r.host_match.is_none()
                && r.role_match == Some(BlueGreenRole::Target)
                && r.action == ConnectAction::Reject),
            "green connects must be rejected"
        );
    }

    #[test]
    fn post_passes_green_through_once_dns_is_removed() {
        let state = state();
        let mut c = blue_green_ctx(BlueGreenPhase::Post);
        c.green_topology_changed = true;
        c.green_dns_removed = true;

        let (_, connect, _) = state.get_status_of_post(&c);

        assert!(
            !connect
                .iter()
                .any(|r| r.role_match == Some(BlueGreenRole::Target)),
            "no green rules remain once its DNS is gone"
        );
    }

    // A deployment can report completion before DNS has propagated. Publishing
    // Completed then would drop routing while blue names still resolve to blue.
    #[test]
    fn completed_falls_back_to_post_until_dns_propagates() {
        let state = state();
        state
            .has_active_switchover_phases
            .store(true, Ordering::Release);
        let c = blue_green_ctx(BlueGreenPhase::Completed);
        let (phase, connect, _) = state.get_status_of_completed(&c);

        assert_eq!(phase, BlueGreenPhase::Post);
        assert!(!connect.is_empty());
    }

    #[test]
    fn completed_installs_no_routing_once_dns_propagates() {
        let state = state();
        let mut c = blue_green_ctx(BlueGreenPhase::Completed);
        c.blue_dns_done = true;
        c.green_dns_removed = true;

        let (phase, connect, execute) = state.get_status_of_completed(&c);

        assert_eq!(phase, BlueGreenPhase::Completed);
        assert!(connect.is_empty());
        assert!(execute.is_empty());
    }

    #[test]
    fn completed_clears_corresponding_nodes_from_the_published_snapshot() {
        let state = state();
        *state.latest_phase.lock() = BlueGreenPhase::Completed;
        *state.blue_dns_update_completed.lock() = true;
        *state.green_dns_removed.lock() = true;
        state.corresponding_nodes.lock().insert(
            BLUE_CLUSTER.to_string(),
            (BLUE_CLUSTER.to_string(), Some(GREEN_CLUSTER.to_string())),
        );

        state.update_summary_status();

        let published = state.status_tx.borrow();
        let published = published.as_ref().expect("published");
        assert_eq!(published.phase, BlueGreenPhase::Completed);
        assert!(published.corresponding_nodes.is_empty());
        // The provider keeps its own copy until reset_context runs.
        assert!(!state.corresponding_nodes.lock().is_empty());
    }

    // ─── Switchover timer ────────────────────────────────────────────────────

    fn expired_timer_state() -> Arc<ProviderState> {
        let state = state_with_timeout(Duration::ZERO);
        state.start_switchover_timer();
        std::thread::sleep(Duration::from_millis(2));
        state
    }

    #[test]
    fn timer_is_armed_once_and_not_restarted() {
        let state = state();
        state.start_switchover_timer();
        let first = *state.switchover_deadline.lock();
        state.start_switchover_timer();
        assert_eq!(*state.switchover_deadline.lock(), first);
    }

    #[test]
    fn timer_is_not_expired_before_it_is_armed() {
        let state = state();
        assert!(!state.is_switchover_timer_expired());
    }

    #[test]
    fn expired_timer_forces_completion() {
        let state = expired_timer_state();
        *state.latest_phase.lock() = BlueGreenPhase::Switchover;

        state.enforce_switchover_timeout_locked();

        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Completed);
        assert_eq!(published_phase(&state), Some(BlueGreenPhase::Completed));
    }

    #[test]
    fn expired_timer_during_rollback_forces_created() {
        let state = expired_timer_state();
        *state.rollback.lock() = true;
        *state.latest_phase.lock() = BlueGreenPhase::Preparation;

        state.enforce_switchover_timeout_locked();

        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Created);
    }

    #[test]
    fn expired_timer_leaves_inactive_phases_alone() {
        let state = expired_timer_state();
        *state.latest_phase.lock() = BlueGreenPhase::Created;

        state.enforce_switchover_timeout_locked();

        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Created);
    }

    // Readers hold no lock, so the timeout check yields to an in-flight monitor
    // callback rather than publishing a phase concurrently with it.
    #[tokio::test]
    async fn reader_timeout_check_yields_while_a_status_update_is_in_flight() {
        let state = expired_timer_state();
        *state.latest_phase.lock() = BlueGreenPhase::Switchover;

        let held = state.process_status_lock.lock().await;
        state.enforce_switchover_timeout();
        assert_eq!(
            *state.latest_phase.lock(),
            BlueGreenPhase::Switchover,
            "must not mutate phase while a callback holds the lock"
        );

        drop(held);
        state.enforce_switchover_timeout();
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Completed);
    }

    // ─── Phase times ─────────────────────────────────────────────────────────

    #[test]
    fn phase_times_record_first_occurrence_only() {
        let state = state();
        state.store_phase_time("IN_PROGRESS");
        state.store_phase_time("IN_PROGRESS");
        assert_eq!(state.phase_times.lock().len(), 1);
    }

    #[test]
    fn phase_times_are_suffixed_during_rollback() {
        let state = state();
        *state.rollback.lock() = true;
        state.store_phase_time("PREPARATION");
        assert_eq!(state.phase_times.lock()[0].event, "PREPARATION (rollback)");
    }

    // ─── IAM host tracking ───────────────────────────────────────────────────

    #[test]
    fn same_name_connect_does_not_mark_names_changed() {
        let state = state();
        state.register_iam_host(GREEN_CLUSTER, GREEN_CLUSTER);
        assert!(!state.all_green_nodes_changed_name.load(Ordering::Acquire));
    }

    #[test]
    fn differing_name_connect_marks_all_names_changed() {
        let state = state();
        state.register_iam_host(GREEN_CLUSTER, BLUE_CLUSTER);
        assert!(state.all_green_nodes_changed_name.load(Ordering::Acquire));
    }

    // Every tracked green host must have changed name, not just the one that reported.
    #[test]
    fn one_unchanged_host_prevents_all_names_changed() {
        let state = state();
        state.register_iam_host(GREEN_CLUSTER, GREEN_CLUSTER);
        state.register_iam_host(GREEN_READER, BLUE_READER);
        assert!(!state.all_green_nodes_changed_name.load(Ordering::Acquire));
    }

    // ─── Blue connection staleness ───────────────────────────────────────────

    #[test]
    fn staleness_marking_waits_until_a_blue_host_is_known() {
        let state = state();
        state.stale_marking_pending.store(true, Ordering::Release);

        state.mark_blue_connections_stale_if_pending();

        assert_eq!(state.switchover_epoch.load(Ordering::Acquire), 0);
        assert!(
            state.stale_marking_pending.load(Ordering::Acquire),
            "the attempt stays pending so a later pass can complete it"
        );
    }

    #[test]
    fn staleness_marking_advances_the_epoch_once_blue_hosts_are_known() {
        let state = state();
        state.stale_marking_pending.store(true, Ordering::Release);
        state
            .role_by_host
            .lock()
            .insert(BLUE_CLUSTER.to_string(), BlueGreenRole::Source);

        state.mark_blue_connections_stale_if_pending();

        assert_eq!(state.switchover_epoch.load(Ordering::Acquire), 1);
        assert!(state.stale_blue_hosts.lock().contains(BLUE_CLUSTER));
        assert!(!state.stale_marking_pending.load(Ordering::Acquire));
    }

    // ─── Change detection ────────────────────────────────────────────────────

    #[test]
    fn status_hash_changes_with_content() {
        let base = interim(BlueGreenPhase::Created);
        let mut other = interim(BlueGreenPhase::Created);
        other.tracked_hostnames = hosts(&[BLUE_CLUSTER]);

        assert_ne!(
            ProviderState::compute_status_hash(&base),
            ProviderState::compute_status_hash(&other)
        );
    }

    #[test]
    fn status_hash_is_stable_for_equal_content() {
        let a = interim(BlueGreenPhase::Post);
        let b = interim(BlueGreenPhase::Post);
        assert_eq!(
            ProviderState::compute_status_hash(&a),
            ProviderState::compute_status_hash(&b)
        );
    }

    // The phase is part of the context hash so a timer-forced completion is not
    // swallowed by the no-change early return on the next report.
    #[test]
    fn context_hash_tracks_the_phase() {
        let state = state();
        let before = state.compute_context_hash();
        *state.latest_phase.lock() = BlueGreenPhase::Post;
        assert_ne!(before, state.compute_context_hash());
    }

    #[test]
    fn context_hash_tracks_dns_flags() {
        let state = state();
        let before = state.compute_context_hash();
        *state.green_dns_removed.lock() = true;
        assert_ne!(before, state.compute_context_hash());
    }

    // ─── reset_context ───────────────────────────────────────────────────────

    #[tokio::test]
    async fn reset_clears_state_and_requests_reinitialisation() {
        let state = state();
        *state.latest_phase.lock() = BlueGreenPhase::Completed;
        *state.rollback.lock() = true;
        *state.blue_dns_update_completed.lock() = true;
        *state.green_dns_removed.lock() = true;
        *state.green_topology_changed.lock() = true;
        state
            .role_by_host
            .lock()
            .insert(BLUE_CLUSTER.to_string(), BlueGreenRole::Source);
        state.corresponding_nodes.lock().insert(
            BLUE_CLUSTER.to_string(),
            (BLUE_CLUSTER.to_string(), Some(GREEN_CLUSTER.to_string())),
        );
        state.store_phase_time("IN_PROGRESS");
        state.update_summary_status();

        state.reset_context();

        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::NotCreated);
        assert!(!*state.rollback.lock());
        assert!(!*state.blue_dns_update_completed.lock());
        assert!(!*state.green_dns_removed.lock());
        assert!(!*state.green_topology_changed.lock());
        assert!(state.role_by_host.lock().is_empty());
        assert!(state.corresponding_nodes.lock().is_empty());
        assert!(state.phase_times.lock().is_empty());
        assert!(state.status_tx.borrow().is_none());
        assert!(state.switchover_deadline.lock().is_none());
        assert!(state.needs_reinit.load(Ordering::Acquire));
    }

    // A connection opened during the previous deployment may not be used until long
    // after it completes, and it can only be recognised as stale by comparing against
    // state that outlives the reset.
    #[tokio::test]
    async fn reset_preserves_the_switchover_epoch_and_blue_host_snapshot() {
        let state = state();
        state.switchover_epoch.store(3, Ordering::Release);
        *state.stale_blue_hosts.lock() = hosts(&[BLUE_CLUSTER]);
        state.stale_marking_pending.store(true, Ordering::Release);

        state.reset_context();

        assert_eq!(state.switchover_epoch.load(Ordering::Acquire), 3);
        assert!(state.stale_blue_hosts.lock().contains(BLUE_CLUSTER));
        assert!(
            !state.stale_marking_pending.load(Ordering::Acquire),
            "an unapplied marking cannot be resolved once the deployment is over"
        );
    }

    // ─── prepare_status, end to end ──────────────────────────────────────────

    fn callback(state: &Arc<ProviderState>) -> PrepareStatusCallback {
        PrepareStatusCallback {
            inner: Arc::clone(state),
        }
    }

    #[tokio::test]
    async fn prepare_status_publishes_and_records_roles() {
        let state = state();
        let cb = callback(&state);
        let mut status = interim(BlueGreenPhase::Created);
        status.tracked_hostnames = hosts(&[BLUE_CLUSTER]);

        cb.prepare_status(BlueGreenRole::Source, &status)
            .await
            .expect("prepare_status");

        assert_eq!(published_phase(&state), Some(BlueGreenPhase::Created));
        assert_eq!(
            state.role_by_host.lock().get(BLUE_CLUSTER),
            Some(&BlueGreenRole::Source)
        );
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Created);
    }

    #[tokio::test]
    async fn prepare_status_skips_unchanged_reports() {
        let state = state();
        let cb = callback(&state);
        let status = interim(BlueGreenPhase::Created);

        cb.prepare_status(BlueGreenRole::Source, &status)
            .await
            .unwrap();
        let first = *state.last_source_hash.lock();

        // A second identical report must take the early return rather than reprocess.
        cb.prepare_status(BlueGreenRole::Source, &status)
            .await
            .unwrap();

        assert_eq!(*state.last_source_hash.lock(), first);
        assert_eq!(published_phase(&state), Some(BlueGreenPhase::Created));
    }

    #[tokio::test]
    async fn entering_switchover_arms_the_timer_and_staleness_marking() {
        let state = state();
        let cb = callback(&state);
        let mut status = interim(BlueGreenPhase::Switchover);
        status.tracked_hostnames = hosts(&[BLUE_CLUSTER]);

        cb.prepare_status(BlueGreenRole::Source, &status)
            .await
            .unwrap();

        assert_eq!(published_phase(&state), Some(BlueGreenPhase::Switchover));
        assert!(state.switchover_deadline.lock().is_some());
        assert!(state.has_active_switchover_phases.load(Ordering::Acquire));
        // role_by_host was populated in the same pass, so the marking applied.
        assert_eq!(state.switchover_epoch.load(Ordering::Acquire), 1);
    }

    /// Drives a switchover to completion. Completion is only published once DNS has
    /// settled on both sides, so this reports it twice.
    async fn state_after_a_completed_switchover(
        state: &Arc<ProviderState>,
    ) -> PrepareStatusCallback {
        let cb = callback(state);

        let mut in_progress = interim(BlueGreenPhase::Switchover);
        in_progress.tracked_hostnames = hosts(&[BLUE_CLUSTER]);
        cb.prepare_status(BlueGreenRole::Source, &in_progress)
            .await
            .unwrap();

        let mut done = interim(BlueGreenPhase::Completed);
        done.tracked_hostnames = hosts(&[BLUE_CLUSTER]);
        done.all_start_topology_ip_changed = true;
        cb.prepare_status(BlueGreenRole::Source, &done)
            .await
            .unwrap();

        let mut green_gone = interim(BlueGreenPhase::Completed);
        green_gone.tracked_hostnames = hosts(&[GREEN_CLUSTER]);
        green_gone.all_start_topology_endpoints_removed = true;
        cb.prepare_status(BlueGreenRole::Target, &green_gone)
            .await
            .unwrap();

        cb
    }

    // Resetting on completion is what let monitors read the status back as active.
    #[tokio::test]
    async fn a_completed_switchover_does_not_reset_while_the_deployment_is_reported() {
        let state = state();
        let _cb = state_after_a_completed_switchover(&state).await;

        assert!(
            !state.needs_reinit.load(Ordering::Acquire),
            "the deployment is still reported, so the context must stand"
        );
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Completed);
    }

    #[tokio::test]
    async fn a_removed_deployment_resets_the_context_after_the_grace_period() {
        let state = state_with_removal_grace(Duration::ZERO);
        let cb = state_after_a_completed_switchover(&state).await;

        cb.prepare_status(BlueGreenRole::Source, &interim(BlueGreenPhase::NotCreated))
            .await
            .unwrap();

        assert!(state.needs_reinit.load(Ordering::Acquire));
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::NotCreated);
    }

    #[tokio::test]
    async fn absence_that_does_not_persist_does_not_reset_the_context() {
        let state = state_with_removal_grace(Duration::from_secs(300));
        let cb = state_after_a_completed_switchover(&state).await;

        cb.prepare_status(BlueGreenRole::Source, &interim(BlueGreenPhase::NotCreated))
            .await
            .unwrap();
        assert!(state.deployment_absent_since.lock().is_some());

        let mut back = interim(BlueGreenPhase::Completed);
        back.tracked_hostnames = hosts(&[BLUE_CLUSTER]);
        cb.prepare_status(BlueGreenRole::Source, &back)
            .await
            .unwrap();

        assert!(
            state.deployment_absent_since.lock().is_none(),
            "the deployment came back, so the removal timer must restart"
        );
        assert!(!state.needs_reinit.load(Ordering::Acquire));
    }

    // Checking only when the status hash changed meant the reset never fired, because
    // an absent deployment reports the same status every poll.
    #[tokio::test]
    async fn a_repeated_absent_report_still_completes_the_removal() {
        let state = state_with_removal_grace(Duration::from_millis(50));
        let cb = state_after_a_completed_switchover(&state).await;

        cb.prepare_status(BlueGreenRole::Source, &interim(BlueGreenPhase::NotCreated))
            .await
            .unwrap();
        assert!(
            !state.needs_reinit.load(Ordering::Acquire),
            "the grace period has not passed yet"
        );

        tokio::time::sleep(Duration::from_millis(60)).await;

        // Identical to the previous report, so this takes the unchanged-hash path.
        cb.prepare_status(BlueGreenRole::Source, &interim(BlueGreenPhase::NotCreated))
            .await
            .unwrap();

        assert!(state.needs_reinit.load(Ordering::Acquire));
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::NotCreated);
    }

    #[tokio::test]
    async fn an_unknown_report_does_not_count_as_a_removed_deployment() {
        let state = state_with_removal_grace(Duration::ZERO);
        let cb = state_after_a_completed_switchover(&state).await;

        cb.prepare_status(BlueGreenRole::Source, &interim(BlueGreenPhase::Unknown))
            .await
            .unwrap();

        assert!(!state.needs_reinit.load(Ordering::Acquire));
    }

    // A deployment deleted before it ever switches over also has to be let go, or the
    // monitors keep polling a deployment that no longer exists.
    #[tokio::test]
    async fn an_idle_deployment_that_is_removed_resets_the_context() {
        let state = state_with_removal_grace(Duration::ZERO);
        let cb = callback(&state);

        let mut created = interim(BlueGreenPhase::Created);
        created.tracked_hostnames = hosts(&[BLUE_CLUSTER]);
        cb.prepare_status(BlueGreenRole::Source, &created)
            .await
            .unwrap();
        assert_eq!(published_phase(&state), Some(BlueGreenPhase::Created));
        assert!(
            !state.has_active_switchover_phases.load(Ordering::Acquire),
            "no switchover has started, so the reset cannot depend on that flag"
        );

        cb.prepare_status(BlueGreenRole::Source, &interim(BlueGreenPhase::NotCreated))
            .await
            .unwrap();

        assert!(state.needs_reinit.load(Ordering::Acquire));
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::NotCreated);
    }

    // A rollback keeps its status information, so waiting for absence cannot end it.
    #[tokio::test]
    async fn a_rolled_back_switchover_resets_the_context() {
        let state = state();
        let cb = callback(&state);

        let mut started = interim(BlueGreenPhase::Preparation);
        started.tracked_hostnames = hosts(&[GREEN_CLUSTER]);
        cb.prepare_status(BlueGreenRole::Target, &started)
            .await
            .unwrap();
        assert!(state.has_active_switchover_phases.load(Ordering::Acquire));

        let mut rolled_back = interim(BlueGreenPhase::Created);
        rolled_back.tracked_hostnames = hosts(&[GREEN_CLUSTER]);
        cb.prepare_status(BlueGreenRole::Target, &rolled_back)
            .await
            .unwrap();

        assert!(state.needs_reinit.load(Ordering::Acquire));
        assert!(!*state.rollback.lock(), "the reset must clear the flag");
        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::NotCreated);
        assert!(state.switchover_deadline.lock().is_none());
    }

    // While `rollback` is set, `update_phase` accepts a lower phase only, so a retried
    // switchover would get no routing at all.
    #[tokio::test]
    async fn a_switchover_retried_after_a_rollback_still_advances_the_phase() {
        let state = state();
        let cb = callback(&state);

        let mut started = interim(BlueGreenPhase::Preparation);
        started.tracked_hostnames = hosts(&[GREEN_CLUSTER]);
        cb.prepare_status(BlueGreenRole::Target, &started)
            .await
            .unwrap();

        let mut rolled_back = interim(BlueGreenPhase::Created);
        rolled_back.tracked_hostnames = hosts(&[GREEN_CLUSTER]);
        cb.prepare_status(BlueGreenRole::Target, &rolled_back)
            .await
            .unwrap();

        let mut retried = interim(BlueGreenPhase::Preparation);
        retried.tracked_hostnames = hosts(&[BLUE_CLUSTER]);
        cb.prepare_status(BlueGreenRole::Source, &retried)
            .await
            .unwrap();

        assert_eq!(published_phase(&state), Some(BlueGreenPhase::Preparation));
    }

    // The green side can be given its metadata first. Reading the silent blue side as a
    // deletion would reset, rediscover the same deployment, and reset again on a loop.
    #[tokio::test]
    async fn absence_before_the_blue_side_reports_does_not_reset_the_context() {
        let state = state_with_removal_grace(Duration::ZERO);
        let cb = callback(&state);

        let mut created = interim(BlueGreenPhase::Created);
        created.tracked_hostnames = hosts(&[GREEN_CLUSTER]);
        cb.prepare_status(BlueGreenRole::Target, &created)
            .await
            .unwrap();

        cb.prepare_status(BlueGreenRole::Source, &interim(BlueGreenPhase::NotCreated))
            .await
            .unwrap();

        assert_eq!(published_phase(&state), Some(BlueGreenPhase::Created));
        assert!(
            !state.needs_reinit.load(Ordering::Acquire),
            "the blue side has never reported this deployment, so it is arriving"
        );
        assert!(
            state.deployment_absent_since.lock().is_none(),
            "the removal timer must not even start"
        );
    }

    // A process that starts mid-switchover has never reset, so its first phase is real.
    #[tokio::test]
    async fn a_first_active_phase_without_a_reset_still_arms_the_active_flag() {
        let state = state();
        let cb = callback(&state);

        let mut post = interim(BlueGreenPhase::Post);
        post.tracked_hostnames = hosts(&[BLUE_CLUSTER]);
        cb.prepare_status(BlueGreenRole::Source, &post)
            .await
            .unwrap();

        assert!(state.has_active_switchover_phases.load(Ordering::Acquire));
    }

    // An unknown report carries no information and must not disturb a phase already
    // established by the other role.
    #[tokio::test]
    async fn unknown_report_does_not_disturb_an_established_phase() {
        let state = state();
        let cb = callback(&state);
        let mut created = interim(BlueGreenPhase::Created);
        created.tracked_hostnames = hosts(&[BLUE_CLUSTER]);
        cb.prepare_status(BlueGreenRole::Source, &created)
            .await
            .unwrap();

        let unknown = interim(BlueGreenPhase::Unknown);
        cb.prepare_status(BlueGreenRole::Target, &unknown)
            .await
            .unwrap();

        assert_eq!(*state.latest_phase.lock(), BlueGreenPhase::Created);
        assert_eq!(published_phase(&state), Some(BlueGreenPhase::Created));
    }

    // ─── Phase timing follows the published phase ────────────────────────────

    fn recorded_events(state: &ProviderState) -> Vec<String> {
        state
            .phase_times
            .lock()
            .iter()
            .map(|e| e.event.clone())
            .collect()
    }

    // A deployment can report completion while DNS is still propagating, in which case
    // Post stays published. Timing Completed from the raw phase would place it in the
    // summary ahead of the DNS events that had to finish first.
    #[test]
    fn phase_time_follows_the_published_phase_not_the_raw_one() {
        let state = state();
        state
            .has_active_switchover_phases
            .store(true, Ordering::Release);
        *state.latest_phase.lock() = BlueGreenPhase::Completed;

        state.update_summary_status();

        let events = recorded_events(&state);
        assert!(
            events.contains(&"POST".to_string()),
            "expected POST, got {events:?}"
        );
        assert!(
            !events.contains(&"COMPLETED".to_string()),
            "COMPLETED must not be timed while Post is still published"
        );
    }

    #[test]
    fn completed_is_timed_once_dns_has_propagated() {
        let state = state();
        *state.latest_phase.lock() = BlueGreenPhase::Completed;
        *state.blue_dns_update_completed.lock() = true;
        *state.green_dns_removed.lock() = true;

        state.update_summary_status();

        assert!(recorded_events(&state).contains(&"COMPLETED".to_string()));
    }

    // Events recorded on the way to a phase must precede it in the summary, so the
    // table reads in causal order rather than showing the phase first.
    #[tokio::test]
    async fn switchover_side_effects_are_timed_before_the_phase() {
        let state = state();
        let cb = callback(&state);
        let mut status = interim(BlueGreenPhase::Switchover);
        status.tracked_hostnames = hosts(&[BLUE_CLUSTER]);

        cb.prepare_status(BlueGreenRole::Source, &status)
            .await
            .unwrap();

        let events = recorded_events(&state);
        let idx = |name: &str| {
            events
                .iter()
                .position(|e| e == name)
                .unwrap_or_else(|| panic!("{name} not recorded, got {events:?}"))
        };

        assert!(idx("Monitors reset - start") < idx("IN_PROGRESS"));
        assert!(idx("Blue connections marked stale") < idx("IN_PROGRESS"));
    }

    #[test]
    fn a_phase_is_timed_once_across_repeated_publishes() {
        let state = state();
        *state.latest_phase.lock() = BlueGreenPhase::Created;

        state.update_summary_status();
        state.update_summary_status();

        let created = recorded_events(&state)
            .iter()
            .filter(|e| *e == "CREATED")
            .count();
        assert_eq!(created, 1);
    }

    // ─── Monitor settings per phase ──────────────────────────────────────────

    /// Attaches a live source/target monitor pair to `state` and returns them.
    ///
    /// The monitors are never started: `update_monitors` only writes their settings,
    /// and starting them would have the loop overwrite those settings from its own
    /// polling. The returned `Arc`s must outlive the assertions, since `state` holds
    /// only `Weak` handles.
    fn attach_monitors(
        state: &Arc<ProviderState>,
    ) -> (Arc<BlueGreenStatusMonitor>, Arc<BlueGreenStatusMonitor>) {
        use super::super::tests::noop_monitor_config;

        let source = Arc::new(
            BlueGreenStatusMonitor::new(noop_monitor_config(BlueGreenRole::Source)).unwrap(),
        );
        let target = Arc::new(
            BlueGreenStatusMonitor::new(noop_monitor_config(BlueGreenRole::Target)).unwrap(),
        );
        *state.source_monitor.lock() = Some(Arc::downgrade(&source));
        *state.target_monitor.lock() = Some(Arc::downgrade(&target));
        (source, target)
    }

    /// Publish `phase` directly, bypassing the routing builders.
    ///
    /// `update_monitors` reads the published phase, and the builders do not always
    /// publish the phase they were given — Completed publishes Post until DNS has
    /// propagated. Publishing straight to the channel keeps these tests about the
    /// phase-to-settings mapping alone.
    fn publish_bare_phase(state: &ProviderState, phase: BlueGreenPhase) {
        let _ = state.status_tx.send_replace(Some(BlueGreenSummaryStatus {
            phase,
            role_by_host: HashMap::new(),
            corresponding_nodes: HashMap::new(),
            connect_routing: Vec::new(),
            execute_routing: Vec::new(),
        }));
    }

    // Polling has to slow down when nothing is happening and speed up across the
    // switchover window, or a switchover is either missed or paid for all the time.
    #[test]
    fn polling_rate_follows_the_published_phase() {
        let state = state();
        let (source, target) = attach_monitors(&state);

        for (phase, expected) in [
            (BlueGreenPhase::NotCreated, IntervalRate::Baseline),
            (BlueGreenPhase::Created, IntervalRate::Increased),
            (BlueGreenPhase::Preparation, IntervalRate::High),
            (BlueGreenPhase::Switchover, IntervalRate::High),
            (BlueGreenPhase::Post, IntervalRate::High),
            (BlueGreenPhase::Completed, IntervalRate::Baseline),
        ] {
            publish_bare_phase(&state, phase);
            state.update_monitors();

            assert_eq!(
                source.interval_rate(),
                expected,
                "source rate for {phase:?}"
            );
            assert_eq!(
                target.interval_rate(),
                expected,
                "target rate for {phase:?}"
            );
        }
    }

    // Endpoint names and IPs are gathered while the deployment is merely Created, and
    // frozen once it starts moving: everything the plugin routes on is derived from
    // that baseline, so re-collecting mid-switchover would redefine it as the thing it
    // is meant to be compared against.
    #[test]
    fn collection_flags_follow_the_published_phase() {
        let state = state();
        let (source, target) = attach_monitors(&state);

        // (phase, collect_ip_addresses, collect_topology, use_ip_address)
        for (phase, collect_ip, collect_topology, use_ip) in [
            (BlueGreenPhase::NotCreated, false, false, false),
            (BlueGreenPhase::Created, true, true, false),
            (BlueGreenPhase::Preparation, false, false, false),
            (BlueGreenPhase::Switchover, false, false, false),
            (BlueGreenPhase::Post, false, false, false),
            (BlueGreenPhase::Completed, false, false, false),
        ] {
            publish_bare_phase(&state, phase);
            state.update_monitors();

            for (label, m) in [("source", &source), ("target", &target)] {
                assert_eq!(
                    m.collects_ip_addresses(),
                    collect_ip,
                    "{label} collect_ip_addresses for {phase:?}"
                );
                assert_eq!(
                    m.collects_topology(),
                    collect_topology,
                    "{label} collect_topology for {phase:?}"
                );
                assert_eq!(
                    m.uses_ip_address(),
                    use_ip,
                    "{label} use_ip_address for {phase:?}"
                );
            }
        }
    }

    // Unknown carries no information, and the summary republishes it as NotCreated.
    // The monitors have to be configured for the phase that was published.
    #[test]
    fn an_unknown_phase_configures_monitors_as_not_created() {
        let state = state();
        let (source, _target) = attach_monitors(&state);

        publish_bare_phase(&state, BlueGreenPhase::Created);
        state.update_monitors();
        assert_eq!(source.interval_rate(), IntervalRate::Increased);

        publish_bare_phase(&state, BlueGreenPhase::Unknown);
        state.update_monitors();
        assert_eq!(source.interval_rate(), IntervalRate::Baseline);
        assert!(!source.collects_topology());
    }

    // A rollback returns the deployment to Created, and the baseline gathered for the
    // abandoned attempt describes a topology that is no longer the one to compare
    // against.
    #[test]
    fn a_rollback_to_created_clears_the_collected_baseline() {
        let state = state();
        let (source, _target) = attach_monitors(&state);

        publish_bare_phase(&state, BlueGreenPhase::Created);
        state.update_monitors();
        assert_eq!(source.baseline_ip_map_len(), 0, "nothing collected yet");

        *state.rollback.lock() = true;
        publish_bare_phase(&state, BlueGreenPhase::Created);
        state.update_monitors();

        assert_eq!(
            source.baseline_ip_map_len(),
            0,
            "a rollback must leave no baseline behind"
        );
    }

    // The provider reaches its monitors through `Weak`, so a monitor dropped between
    // status reports must degrade to a no-op rather than taking the update down.
    #[test]
    fn update_monitors_tolerates_dropped_monitors() {
        let state = state();
        {
            let (_source, _target) = attach_monitors(&state);
        }

        publish_bare_phase(&state, BlueGreenPhase::Switchover);
        state.update_monitors();

        assert!(
            state
                .source_monitor
                .lock()
                .as_ref()
                .is_some_and(|w| w.upgrade().is_none()),
            "the handle should still be present but no longer upgradable"
        );
    }

    // ─── Concurrent readers ──────────────────────────────────────────────────

    // Readers take the status without holding the lock the monitor callbacks
    // serialize on, so the phase and the routing published with it have to travel
    // together. A Completed phase paired with switchover routing would mean a reader
    // had seen half of one update and half of another.
    #[tokio::test]
    async fn concurrent_readers_never_see_a_phase_paired_with_foreign_routing() {
        let state = state();
        let cb = Arc::new(callback(&state));
        let stop = Arc::new(AtomicBool::new(false));

        let mut readers = Vec::new();
        for _ in 0..8 {
            let state = Arc::clone(&state);
            let stop = Arc::clone(&stop);
            readers.push(tokio::spawn(async move {
                let mut observed = 0usize;
                while !stop.load(Ordering::Acquire) {
                    if let Some(status) = state.status_tx.borrow().clone() {
                        observed += 1;
                        if status.phase == BlueGreenPhase::Completed {
                            assert!(
                                status.connect_routing.is_empty()
                                    && status.execute_routing.is_empty(),
                                "Completed was published with routing attached: {:?}",
                                status.connect_routing
                            );
                        }
                        if status.phase == BlueGreenPhase::NotCreated {
                            assert!(
                                status.connect_routing.is_empty()
                                    && status.execute_routing.is_empty(),
                                "NotCreated was published with routing attached"
                            );
                        }
                    }
                    tokio::task::yield_now().await;
                }
                observed
            }));
        }

        for phase in [
            BlueGreenPhase::Created,
            BlueGreenPhase::Preparation,
            BlueGreenPhase::Switchover,
            BlueGreenPhase::Post,
            BlueGreenPhase::Completed,
        ] {
            let mut status = interim(phase);
            status.tracked_hostnames = hosts(&[BLUE_CLUSTER]);
            cb.prepare_status(BlueGreenRole::Source, &status)
                .await
                .unwrap();

            let mut target_status = interim(phase);
            target_status.tracked_hostnames = hosts(&[GREEN_CLUSTER]);
            cb.prepare_status(BlueGreenRole::Target, &target_status)
                .await
                .unwrap();

            tokio::task::yield_now().await;
        }

        stop.store(true, Ordering::Release);

        let mut total = 0usize;
        for reader in readers {
            total += reader.await.expect("no reader panicked");
        }
        assert!(
            total > 0,
            "readers should have observed at least one status"
        );
    }

    // A reader must never block a monitor update. `summary_status` enforces the
    // switchover timeout on the reading path, and it does so with `try_lock` for
    // exactly this reason.
    #[tokio::test]
    async fn readers_do_not_block_a_status_update() {
        let state = expired_timer_state();
        *state.latest_phase.lock() = BlueGreenPhase::Switchover;
        state.update_summary_status();

        // Hold the processing lock, standing in for an update in flight.
        let guard = state.process_status_lock.lock().await;

        let reader = {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                for _ in 0..1_000 {
                    let _ = state.status_tx.borrow().clone();
                    state.enforce_switchover_timeout();
                }
            })
        };

        // The reader has to finish while the lock is still held.
        tokio::time::timeout(Duration::from_secs(5), reader)
            .await
            .expect("readers must not block on an in-flight update")
            .expect("no reader panicked");

        drop(guard);
    }
}
