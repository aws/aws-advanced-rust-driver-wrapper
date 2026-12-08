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

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU16, AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::DatabaseDialect;
use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::MonitoringConnectFn;
use crate::host_list_provider::rds_host_list_provider::RdsHostListProvider;
use crate::host_list_provider::traits::HostListProvider;
use crate::properties::Properties;
use crate::rds_utils;

use super::config::BlueGreenMonitorConfig;
use super::dns;
use super::error::BlueGreenMonitorError;
use super::interval_map::StatusCheckIntervalMap;
use super::monitor_utils;
use super::status;
use super::topology;
use super::traits::{
    DnsResolver, MonitorConnectFn, MonitorConnection, StatusProvider, StatusQueryError,
    TokioDnsResolver,
};
use super::types::{BlueGreenPhase, BlueGreenRole, InterimBlueGreenStatus, IntervalRate};

const DNS_RESOLVE_TIMEOUT: Duration = Duration::from_secs(2);

/// Internal state for the blue/green status monitor loop.
///
/// # Lock ordering
///
/// When acquiring multiple locks, follow this order to prevent deadlocks:
///   1. `connection` (tokio::sync::Mutex — held across awaits)
///   2. `connecting_host`
///   3. `connected_ip`
///   4. `current_phase` / `current_version`
///   5. `tracked_hostnames`
///   6. `baseline_ip_map` / `current_ip_map`
///   7. `baseline_topology` / `current_topology`
///   8. `writer_host`
///   9. `topology_provider`
///   10. `cancel_token`
///
/// Most functions hold only one lock at a time. The `connection` tokio mutex is
/// never held simultaneously with any `parking_lot::Mutex` except transiently
/// in `collect_status` (which drops `connection` before taking other locks).
pub(crate) struct MonitorState {
    /// Cancellation for the run currently in flight.
    ///
    /// A `CancellationToken` cannot be un-cancelled, so a monitor that may be
    /// started again cannot share one across runs. `start` installs a fresh token
    /// and hands it to the loop it spawns; this field is how `cancel` and `stop`
    /// reach whichever run is live.
    pub(crate) cancel_token: Mutex<CancellationToken>,
    /// Advances once per `start`. A loop compares the value it was given against
    /// this one to tell whether it is still the current run.
    pub(crate) run_generation: AtomicU64,
    pub(crate) notify: Notify,
    pub(crate) running: AtomicBool,

    pub(crate) interval_rate: AtomicU8,
    pub(crate) panic_mode: AtomicBool,
    pub(crate) interval_map: StatusCheckIntervalMap,
    pub(crate) shutdown_timeout: Duration,
    pub(crate) status_query_timeout: Duration,
    pub(crate) topology_query_timeout: Duration,

    pub(crate) collect_ip_addresses: AtomicBool,
    pub(crate) collect_topology: AtomicBool,
    pub(crate) use_ip_address: AtomicBool,

    pub(crate) baseline_ip_map: Mutex<HashMap<String, IpAddr>>,
    pub(crate) current_ip_map: Mutex<HashMap<String, Option<IpAddr>>>,
    pub(crate) baseline_topology: Mutex<HashSet<String>>,
    pub(crate) current_topology: Mutex<HashSet<String>>,
    pub(crate) writer_host: Mutex<Option<String>>,
    pub(crate) tracked_hostnames: Mutex<HashSet<String>>,

    pub(crate) all_start_topology_ip_changed: AtomicBool,
    pub(crate) all_start_topology_endpoints_removed: AtomicBool,
    pub(crate) all_topology_changed: AtomicBool,

    pub(crate) current_phase: Mutex<BlueGreenPhase>,
    pub(crate) current_version: Mutex<String>,
    pub(crate) current_port: AtomicU16,

    pub(crate) role: BlueGreenRole,
    pub(crate) status_provider: Arc<dyn StatusProvider>,
    pub(crate) connection_provider: MonitorConnectFn,
    pub(crate) dns_resolver: Arc<dyn DnsResolver>,
    pub(crate) database_dialect: DatabaseDialect,
    pub(crate) connecting_host: Mutex<Option<HostSpec>>,
    pub(crate) connection: tokio::sync::Mutex<Option<Box<dyn MonitorConnection>>>,
    pub(crate) connected_ip: Mutex<Option<IpAddr>>,
    pub(crate) connection_host_spec_correct: AtomicBool,
    pub(crate) connection_timeout: Duration,
    pub(crate) props: Properties,
    pub(crate) bgd_id: String,
    /// Precomputed "bgd_id: '<id>', <role>" prefix for log messages.
    pub(crate) log_tag: String,
    pub(crate) monitoring_connect_fn: MonitoringConnectFn,
    pub(crate) core_services: Arc<CoreServicesContainer>,
    /// Dedicated topology provider (lazily created after connection correctness is confirmed).
    /// Uses its own cluster ID and background monitor for independent topology refresh.
    pub(crate) topology_provider: Mutex<Option<Arc<RdsHostListProvider>>>,
    /// In-flight connect attempt, so the monitoring loop never blocks on connecting
    /// and never starts a second attempt while one is running.
    pub(crate) open_connection_task: Mutex<Option<JoinHandle<()>>>,
}

/// Liveness probe, bounded by `timeout`.
///
/// The probe is a round trip, and it runs while the connection lock is held on the
/// monitoring loop. A half-open socket can accept the query and never answer, so an
/// unbounded probe stalls status reporting for as long as the peer stays silent.
/// A probe that does not answer in time is treated as a dead connection: that costs
/// a reconnect, where waiting costs the monitor.
async fn is_valid_within(conn: &dyn MonitorConnection, timeout: Duration) -> bool {
    tokio::time::timeout(timeout, conn.is_valid())
        .await
        .unwrap_or(false)
}

pub(crate) async fn open_connection(state: &Arc<MonitorState>) {
    // Check if existing connection is still valid
    {
        let mut conn_guard = state.connection.lock().await;
        if let Some(ref conn) = *conn_guard
            && is_valid_within(&**conn, state.status_query_timeout).await
        {
            return;
        }
        *conn_guard = None;
    }

    // No valid connection — enter panic mode
    monitor_utils::enter_panic_mode(&state.panic_mode, &state.notify);

    // Connecting runs off the monitoring loop so status polling keeps its cadence,
    // and only one attempt is in flight at a time.
    {
        let mut task_guard = state.open_connection_task.lock();
        match task_guard.as_ref() {
            Some(handle) if !handle.is_finished() => return,
            _ => *task_guard = None,
        }
    }

    let task_state = Arc::clone(state);
    let handle = tokio::spawn(async move {
        connect_now(&task_state).await;
    });
    *state.open_connection_task.lock() = Some(handle);
}

async fn connect_now(state: &MonitorState) {
    // Determine which host to connect to
    let host = {
        let connecting = state.connecting_host.lock();
        match connecting.clone() {
            Some(h) => h,
            None => return,
        }
    };

    let use_ip = state.use_ip_address.load(Ordering::Acquire);
    let connected_ip = *state.connected_ip.lock();
    let timeout = state.connection_timeout;

    if use_ip && connected_ip.is_some() {
        // Parallel connection racing to minimize disconnected time
        let mut candidate_ips: HashSet<IpAddr> =
            state.baseline_ip_map.lock().values().copied().collect();

        if let Some(prev_ip) = connected_ip {
            candidate_ips.insert(prev_ip);
        }

        if !candidate_ips.is_empty() {
            log::debug!(
                "[{}] Opening connection with IPs: {:?}",
                state.log_tag,
                candidate_ips
            );
            if let Some((conn, winner_ip)) =
                try_connect_to_all_instances(state, &host, &candidate_ips, timeout).await
            {
                log::debug!(
                    "[{}] Opened connection with IP: {}",
                    state.log_tag,
                    winner_ip
                );
                *state.connected_ip.lock() = Some(winner_ip);
                *state.connection.lock().await = Some(conn);
                monitor_utils::exit_panic_mode(&state.panic_mode, &state.notify);
                return;
            }
        }

        // All parallel attempts failed — stay in panic mode, retry next cycle
        log::debug!(
            "[{}] All parallel connection attempts failed",
            state.log_tag
        );
    } else {
        // Single connection attempt (non-IP mode or no prior IP known)
        log::debug!("[{}] Opening connection to {}", state.log_tag, host.host);

        // Dialing the endpoint by name, so the auth plugin's own default token host
        // is already the right one.
        let result = tokio::time::timeout(timeout, (state.connection_provider)(&host, None)).await;

        match result {
            Ok(Ok(conn)) => {
                let ip = state
                    .dns_resolver
                    .resolve(&host.host)
                    .await
                    .ok()
                    .and_then(|addrs| addrs.into_iter().next());
                *state.connected_ip.lock() = ip;
                *state.connection.lock().await = Some(conn);
                monitor_utils::exit_panic_mode(&state.panic_mode, &state.notify);
                log::debug!("[{}] Opened connection to {}", state.log_tag, host.host);
            }
            Ok(Err(e)) => {
                log::debug!("[{}] Connection failed: {e}", state.log_tag);
                *state.connection.lock().await = None;
            }
            Err(_) => {
                log::debug!("[{}] Connection timed out", state.log_tag);
                *state.connection.lock().await = None;
            }
        }
    }
}

/// Races connections to all candidate IPs in parallel.
/// Returns the first successful connection and its IP, or None if all fail.
/// Non-winning connections are explicitly closed; in-flight tasks are aborted
/// once a winner is found or the timeout expires.
async fn try_connect_to_all_instances(
    state: &MonitorState,
    host_template: &HostSpec,
    candidate_ips: &HashSet<IpAddr>,
    timeout: Duration,
) -> Option<(Box<dyn MonitorConnection>, IpAddr)> {
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;

    // Channel with capacity for all candidates — ensures no task blocks on send
    let (tx, mut rx) = mpsc::channel(candidate_ips.len());
    let mut handles: Vec<JoinHandle<()>> = Vec::with_capacity(candidate_ips.len());

    // An address cannot be the name an authentication token is signed for, so every
    // attempt names the endpoint these addresses were resolved from instead. An
    // endpoint that is itself an address leaves the choice alone, having no name to
    // offer.
    let iam_host: Option<String> =
        (!rds_utils::is_ip(&host_template.host)).then(|| host_template.host.clone());

    for &ip in candidate_ips {
        let connect = Arc::clone(&state.connection_provider);
        let mut ip_host = host_template.clone();
        ip_host.host = ip.to_string();
        let tx = tx.clone();
        let iam_host = iam_host.clone();

        let handle = tokio::spawn(async move {
            if let Ok(conn) = (connect)(&ip_host, iam_host.as_deref()).await {
                // Send result — if channel is closed (winner already picked), conn will
                // be returned in the Err and closed below.
                if let Err(err) = tx.send((conn, ip)).await {
                    // Channel closed or full — we lost the race. Close this connection.
                    let (mut loser_conn, _) = err.0;
                    loser_conn.close().await;
                }
            }
        });
        handles.push(handle);
    }

    // Drop our sender so the channel closes once all tasks finish
    drop(tx);

    // Wait for the first successful connection or timeout
    let winner = match tokio::time::timeout(timeout, rx.recv()).await {
        Ok(Some((conn, ip))) => Some((conn, ip)),
        _ => None,
    };

    // Abort all remaining in-flight tasks to prevent connection leaks from
    // tasks that succeed after the winner is selected or after timeout.
    for handle in &handles {
        handle.abort();
    }

    // Close any connections that arrived in the channel before abort took effect
    rx.close();
    while let Ok((mut conn, _)) = rx.try_recv() {
        conn.close().await;
    }

    winner
}

/// The monitoring loop for a single run.
///
/// `cancel` is the token for this run specifically, taken by value rather than read
/// from `state` so a loop can never observe a successor's token. `generation`
/// identifies the run, and is used at exit to decide whether clearing the running
/// flag would step on a monitor that has already been started again.
pub(crate) async fn monitor_loop(
    state: Arc<MonitorState>,
    cancel: CancellationToken,
    generation: u64,
) {
    loop {
        if cancel.is_cancelled() {
            break;
        }

        let old_phase = *state.current_phase.lock();

        open_connection(&state).await;
        collect_status(&state).await;
        collect_topology(&state).await;
        collect_ip_addresses(&state).await;
        update_ip_address_flags(&state);

        let current_phase = *state.current_phase.lock();
        if old_phase != current_phase {
            log::info!(
                "[{}] Status changed: {:?} -> {:?}",
                state.log_tag,
                old_phase,
                current_phase
            );
        }

        let status = build_interim_status(&state);
        if let Err(e) = state
            .status_provider
            .prepare_status(state.role, &status)
            .await
        {
            log::error!("[{}] StatusProvider callback error: {e}", state.log_tag);
        }

        // Interruptible delay at the bottom of the loop
        let panic_mode = state.panic_mode.load(Ordering::Acquire);
        let rate_val = state.interval_rate.load(Ordering::Acquire);
        let rate = IntervalRate::try_from(rate_val).unwrap_or(IntervalRate::Baseline);
        let effective_rate = monitor_utils::effective_interval_rate(panic_mode, rate);
        let delay = state.interval_map.get(effective_rate);

        // The delay is observed in full unless the panic flag or interval rate
        // actually changes. A notification that leaves both unchanged must not cut
        // the wait short, otherwise a repeatedly failing probe spins the loop.
        let wait_deadline = tokio::time::Instant::now() + delay;
        let mut cancelled = false;
        loop {
            let remaining = wait_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }

            tokio::select! {
                _ = cancel.cancelled() => {
                    cancelled = true;
                    break;
                }
                _ = state.notify.notified() => {
                    let panic_now = state.panic_mode.load(Ordering::Acquire);
                    let rate_now = state.interval_rate.load(Ordering::Acquire);
                    if panic_now != panic_mode || rate_now != rate_val {
                        break;
                    }
                }
                _ = tokio::time::sleep(remaining) => {
                    break;
                }
            }
        }

        if cancelled {
            break;
        }
    }

    // Cleanup: abort any in-flight connect, then close connection on exit
    if let Some(handle) = state.open_connection_task.lock().take() {
        handle.abort();
    }

    let mut conn_guard = state.connection.lock().await;
    if let Some(mut conn) = conn_guard.take() {
        conn.close().await;
    }
    drop(conn_guard);

    // Stop the dedicated topology provider if one was created
    {
        let provider = state.topology_provider.lock().take();
        if let Some(provider) = provider {
            provider.stop_monitor();
        }
    }

    // Only the current run may clear the flag. `cancel` does not wait for the loop
    // to wind down, so a cancelled run can still be here when `start` spawns its
    // replacement — and clearing the flag then would report the successor as
    // stopped while it is polling.
    if state.run_generation.load(Ordering::Acquire) == generation {
        state.running.store(false, Ordering::Release);
    }
}

async fn collect_topology(state: &MonitorState) {
    // Only collect topology once connection correctness is confirmed.
    // Before that, topology data would be from the wrong cluster.
    if !state.connection_host_spec_correct.load(Ordering::Acquire) {
        return;
    }

    let collecting = state.collect_topology.load(Ordering::Acquire);

    // Lazily create the dedicated RdsHostListProvider on first use.
    let provider = get_or_create_topology_provider(state);
    let Some(provider) = provider else {
        return;
    };

    // Use the provider's force_refresh to get topology with full HostRole info.
    // Wrap in a timeout to prevent blocking the monitoring loop during switchover transitions.
    //
    // Refreshing is always active rather than reading the provider's cache. A cached read
    // depends on the provider's background monitor having kept that cache warm, and that
    // monitor's lifetime is extended only when its data is read successfully — so once the
    // cache is cleared, as it is at switchover, a read returns nothing, the monitor is
    // treated as unused and retired, and nothing refills the cache. Detection then waits on
    // unrelated activity to refresh topology.
    let refresh_result = tokio::time::timeout(
        state.topology_query_timeout,
        provider.force_refresh(&state.props),
    )
    .await;

    match refresh_result {
        Ok(Ok(hosts)) if !hosts.is_empty() => {
            log::debug!(
                "[{}] Topology refreshed via provider: {} hosts: {:?}",
                state.log_tag,
                hosts.len(),
                hosts.iter().map(|h| h.host.as_str()).collect::<Vec<_>>()
            );
            let host_set: HashSet<String> = hosts.iter().map(|h| h.host.to_lowercase()).collect();
            *state.current_topology.lock() = host_set.clone();

            // The writer name is captured on the same condition as the baseline it
            // describes. `baseline_topology` is a set of names with no roles attached,
            // so the writer has to be named separately — but it identifies a host
            // *within* that baseline, and the baseline is frozen once collection stops.
            //
            // Refreshing it independently lets the two disagree: during POST the green
            // nodes take over the blue names, so a live refresh renames the writer to a
            // host the frozen baseline has never heard of. Corresponding-node mapping
            // then fails to locate the green writer and reports no counterpart, which
            // suspends connects to the blue writer until they time out.
            if collecting {
                if let Some(writer) = hosts.iter().find(|h| h.role == HostRole::Writer) {
                    *state.writer_host.lock() = Some(writer.host.to_lowercase());
                }

                let mut tracked = state.tracked_hostnames.lock();
                tracked.extend(host_set);
            }
        }
        Ok(Ok(_)) => {
            log::debug!(
                "[{}] Topology provider returned empty result",
                state.log_tag
            );
        }
        Ok(Err(e)) => {
            log::debug!("[{}] Topology provider refresh failed: {e}", state.log_tag);
        }
        Err(_) => {
            log::debug!("[{}] Topology provider refresh timed out", state.log_tag);
        }
    }
}

/// Creates or returns the dedicated RdsHostListProvider for this monitor.
/// Uses a unique cluster ID to isolate from the main connection's topology cache.
fn get_or_create_topology_provider(state: &MonitorState) -> Option<Arc<RdsHostListProvider>> {
    // Fast path: already created
    {
        let guard = state.topology_provider.lock();
        if let Some(ref provider) = *guard {
            return Some(Arc::clone(provider));
        }
    }

    // Need to create it. Requires a monitoring_connect_fn.
    let connect_fn = state.monitoring_connect_fn.clone();

    // Build props pointing at the confirmed connection endpoint.
    let mut provider_props = state.props.clone();
    if let Some(ref host_spec) = *state.connecting_host.lock() {
        provider_props.set("host", &host_spec.host);
        provider_props.set("port", host_spec.port.to_string());
    }

    // Synthetic cluster ID to avoid colliding with the main connection's topology cache.
    let role_str = match state.role {
        BlueGreenRole::Source => "SOURCE",
        BlueGreenRole::Target => "TARGET",
    };
    let unique_cluster_id = format!("{}::{}::bg-topology", state.bgd_id, role_str);
    provider_props.set("cluster_id", unique_cluster_id);

    let dialect_confirmed = Arc::new(AtomicBool::new(true));
    match RdsHostListProvider::new(
        provider_props,
        dialect_confirmed,
        state.database_dialect,
        Arc::clone(&state.core_services),
    ) {
        Ok(provider) => {
            provider.set_connect_fn(connect_fn);
            let provider = Arc::new(provider);
            *state.topology_provider.lock() = Some(Arc::clone(&provider));
            log::debug!("[{}] Created dedicated topology provider", state.log_tag);
            Some(provider)
        }
        Err(e) => {
            log::warn!(
                "[{}] Failed to create topology provider: {e}",
                state.log_tag
            );
            None
        }
    }
}

async fn collect_status(state: &MonitorState) {
    let mut conn_guard = state.connection.lock().await;
    let Some(ref conn) = *conn_guard else {
        return;
    };

    // Check if blue/green status table is available
    let availability = tokio::time::timeout(state.status_query_timeout, conn.is_status_available())
        .await
        .unwrap_or_else(|_| Err("blue/green status availability check timed out".into()));

    match availability {
        Ok(true) => {}
        Ok(false) => {
            // No metadata reported. Confirm the connection is still usable before
            // concluding the deployment does not exist; a dead connection has to
            // be torn down and retried instead.
            if is_valid_within(&**conn, state.status_query_timeout).await {
                *state.current_phase.lock() = BlueGreenPhase::NotCreated;
                log::debug!(
                    "[{}] Status not available, phase set to NotCreated",
                    state.log_tag
                );
            } else {
                log::debug!(
                    "[{}] Connection lost during status availability check",
                    state.log_tag
                );
                *conn_guard = None;
                drop(conn_guard);
                *state.current_phase.lock() = BlueGreenPhase::Unknown;
                monitor_utils::enter_panic_mode(&state.panic_mode, &state.notify);
            }
            return;
        }
        Err(e) => {
            // Connection may have closed during the check
            log::debug!("[{}] Status availability check failed: {e}", state.log_tag);
            *conn_guard = None;
            drop(conn_guard);
            *state.current_phase.lock() = BlueGreenPhase::Unknown;
            monitor_utils::enter_panic_mode(&state.panic_mode, &state.notify);
            return;
        }
    }

    // Execute the status query
    let status_rows = tokio::time::timeout(state.status_query_timeout, conn.query_status())
        .await
        .unwrap_or_else(|_| {
            Err(StatusQueryError::ConnectionUnusable(
                "blue/green status query timed out".to_string(),
            ))
        });

    match status_rows {
        Ok(rows) => {
            drop(conn_guard);

            let entries: Vec<_> = match status::parse_status_rows(rows) {
                Ok(parsed) => parsed
                    .into_iter()
                    .filter(|entry| entry.role == state.role)
                    .collect(),
                Err(e) => {
                    // Keep the phase and the connection as they are. A batch this
                    // driver cannot interpret must not be read as an absent or
                    // regressed deployment.
                    log::warn!(
                        "[{}] Discarding blue/green status batch, keeping phase {:?}: {e}",
                        state.log_tag,
                        *state.current_phase.lock()
                    );
                    return;
                }
            };

            // Update phase/version/port from status entries
            let selected_endpoint = if let Some((phase, version, port, endpoint)) =
                status::update_phase_from_status(&entries, state.role)
            {
                *state.current_phase.lock() = phase;
                *state.current_version.lock() = version;
                state.current_port.store(port, Ordering::Release);
                Some((endpoint, port))
            } else {
                if entries.is_empty() {
                    // No entries — normal after BGD completes (old cluster separated)
                    if state.role != BlueGreenRole::Source {
                        log::debug!("[{}] No entries in status table", state.log_tag);
                    }
                    *state.current_phase.lock() = BlueGreenPhase::Unknown;
                }
                None
            };

            // Extract and track hostnames from this monitor's own status entries.
            // Endpoints belonging to the other role are excluded: they would otherwise
            // be attributed to this monitor's role and pulled into its DNS baseline,
            // where they can never satisfy the IP-change checks.
            let hostnames = status::extract_hostnames_from_status(&entries);
            let collecting = state.collect_topology.load(Ordering::Acquire);
            log::debug!(
                "[{}] Status entries: {} total, {} hostnames extracted, collecting={}",
                state.log_tag,
                entries.len(),
                hostnames.len(),
                collecting
            );
            if !hostnames.is_empty() && collecting {
                let mut tracked = state.tracked_hostnames.lock();
                tracked.extend(hostnames);
                log::debug!(
                    "[{}] tracked_hostnames now has {} entries",
                    state.log_tag,
                    tracked.len()
                );
            }

            // Connection correctness validation
            if !state.connection_host_spec_correct.load(Ordering::Acquire)
                && let Some((ref endpoint, port)) = selected_endpoint
            {
                let status_ip = state
                    .dns_resolver
                    .resolve(endpoint)
                    .await
                    .ok()
                    .and_then(|addrs| addrs.into_iter().next());
                let connected_ip = *state.connected_ip.lock();

                if monitor_utils::should_reconnect_for_ip(connected_ip, status_ip) {
                    log::info!(
                        "[{}] Connected to wrong cluster (IP {:?} != {:?}), reconnecting to {}",
                        state.log_tag,
                        connected_ip,
                        status_ip,
                        endpoint
                    );
                    let new_host =
                        HostSpec::new(String::new(), endpoint.clone(), port, HostRole::Writer, 0);
                    *state.connection.lock().await = None;
                    *state.connecting_host.lock() = Some(new_host);
                    state
                        .connection_host_spec_correct
                        .store(true, Ordering::Release);
                    monitor_utils::enter_panic_mode(&state.panic_mode, &state.notify);
                } else {
                    log::debug!(
                        "[{}] Connection confirmed to correct cluster",
                        state.log_tag
                    );
                    state
                        .connection_host_spec_correct
                        .store(true, Ordering::Release);
                    monitor_utils::exit_panic_mode(&state.panic_mode, &state.notify);
                }
            }
        }
        Err(StatusQueryError::MetadataUnavailable(msg)) => {
            drop(conn_guard);
            *state.current_phase.lock() = BlueGreenPhase::NotCreated;
            log::debug!(
                "[{}] Status query reported no deployment metadata, phase set to NotCreated: {msg}",
                state.log_tag
            );
        }
        Err(StatusQueryError::ConnectionUnusable(msg)) => {
            log::debug!("[{}] Status query failed: {msg}", state.log_tag);
            *conn_guard = None;
            drop(conn_guard);
            monitor_utils::enter_panic_mode(&state.panic_mode, &state.notify);
        }
    }
}

async fn collect_ip_addresses(state: &MonitorState) {
    let hostnames = state.tracked_hostnames.lock().clone();
    if hostnames.is_empty() {
        return;
    }

    let current_map =
        dns::resolve_endpoints(state.dns_resolver.as_ref(), &hostnames, DNS_RESOLVE_TIMEOUT).await;
    let collecting = state.collect_ip_addresses.load(Ordering::Acquire);

    {
        let baseline = state.baseline_ip_map.lock();
        if let Some(new_baseline) =
            dns::establish_baseline_ip_map(&baseline, &current_map, collecting)
        {
            drop(baseline);
            *state.baseline_ip_map.lock() = new_baseline;
        }
    }

    *state.current_ip_map.lock() = current_map;
}

fn update_ip_address_flags(state: &MonitorState) {
    // If still collecting topology, flags are not meaningful yet
    if state.collect_topology.load(Ordering::Acquire) {
        state
            .all_start_topology_ip_changed
            .store(false, Ordering::Release);
        state
            .all_start_topology_endpoints_removed
            .store(false, Ordering::Release);
        state.all_topology_changed.store(false, Ordering::Release);
        return;
    }

    // IP change detection — only when collection phase is done
    if !state.collect_ip_addresses.load(Ordering::Acquire) {
        let baseline = state.baseline_ip_map.lock();
        let current = state.current_ip_map.lock();
        let domain = state.baseline_topology.lock();
        let (all_ip_changed, _) = dns::detect_ip_changes(&domain, &baseline, &current);
        state
            .all_start_topology_ip_changed
            .store(all_ip_changed, Ordering::Release);
    }

    // Endpoint removal detection — computed unconditionally (evaluated outside the
    // collectIpAddresses guard so it's always up-to-date)
    {
        let baseline = state.baseline_ip_map.lock();
        let current = state.current_ip_map.lock();
        let domain = state.baseline_topology.lock();
        let (_, all_removed) = dns::detect_ip_changes(&domain, &baseline, &current);
        state
            .all_start_topology_endpoints_removed
            .store(all_removed, Ordering::Release);
    }

    // Topology change detection
    {
        let current_topology = state.current_topology.lock().clone();
        let baseline = state.baseline_topology.lock().clone();
        let collecting = state.collect_topology.load(Ordering::Acquire);

        if let Some(new_baseline) =
            topology::establish_baseline_topology(&baseline, &current_topology, collecting)
        {
            *state.baseline_topology.lock() = new_baseline;
        }

        let changed =
            topology::detect_topology_changes(&state.baseline_topology.lock(), &current_topology);
        state.all_topology_changed.store(changed, Ordering::Release);
    }
}

fn build_interim_status(state: &MonitorState) -> InterimBlueGreenStatus {
    InterimBlueGreenStatus {
        phase: *state.current_phase.lock(),
        version: state.current_version.lock().clone(),
        port: state.current_port.load(Ordering::Acquire),
        baseline_topology: state.baseline_topology.lock().clone(),
        current_topology: state.current_topology.lock().clone(),
        baseline_ip_map: state.baseline_ip_map.lock().clone(),
        current_ip_map: state.current_ip_map.lock().clone(),
        tracked_hostnames: state.tracked_hostnames.lock().clone(),
        all_start_topology_ip_changed: state.all_start_topology_ip_changed.load(Ordering::Acquire),
        all_start_topology_endpoints_removed: state
            .all_start_topology_endpoints_removed
            .load(Ordering::Acquire),
        all_topology_changed: state.all_topology_changed.load(Ordering::Acquire),
        writer_host: state.writer_host.lock().clone(),
    }
}

pub struct BlueGreenStatusMonitor {
    state: Arc<MonitorState>,
    /// Handle to the spawned loop.
    ///
    /// Owned by the handle type rather than by `MonitorState`, which the loop task
    /// also holds: a handle stored inside the shared state would be a task holding
    /// its own join handle, unreachable from outside and so impossible to stop.
    task_handle: Mutex<Option<JoinHandle<()>>>,
}

impl BlueGreenStatusMonitor {
    pub fn new(config: BlueGreenMonitorConfig) -> Result<Self, BlueGreenMonitorError> {
        let log_tag = format!("bgd_id: '{}', {:?}", config.bgd_id, config.role);

        let state = MonitorState {
            cancel_token: Mutex::new(CancellationToken::new()),
            run_generation: AtomicU64::new(0),
            notify: Notify::new(),
            running: AtomicBool::new(false),
            open_connection_task: Mutex::new(None),

            interval_rate: AtomicU8::new(IntervalRate::Baseline as u8),
            panic_mode: AtomicBool::new(true),
            interval_map: config.interval_map,
            shutdown_timeout: config.shutdown_timeout,
            status_query_timeout: config.status_query_timeout,
            topology_query_timeout: config.topology_query_timeout,

            collect_ip_addresses: AtomicBool::new(config.collect_ip_addresses),
            collect_topology: AtomicBool::new(config.collect_topology),
            use_ip_address: AtomicBool::new(config.use_ip_address),

            baseline_ip_map: Mutex::new(HashMap::new()),
            current_ip_map: Mutex::new(HashMap::new()),
            baseline_topology: Mutex::new(HashSet::new()),
            current_topology: Mutex::new(HashSet::new()),
            writer_host: Mutex::new(None),
            tracked_hostnames: Mutex::new(HashSet::new()),

            all_start_topology_ip_changed: AtomicBool::new(false),
            all_start_topology_endpoints_removed: AtomicBool::new(false),
            all_topology_changed: AtomicBool::new(false),

            current_phase: Mutex::new(BlueGreenPhase::Unknown),
            current_version: Mutex::new(String::new()),
            current_port: AtomicU16::new(0),

            role: config.role,
            status_provider: config.status_provider,
            connection_provider: config.connection_provider,
            dns_resolver: Arc::new(TokioDnsResolver),
            database_dialect: config.database_dialect,
            connecting_host: Mutex::new(config.initial_hosts.into_iter().next()),
            connection: tokio::sync::Mutex::new(None),
            connected_ip: Mutex::new(None),
            connection_host_spec_correct: AtomicBool::new(false),
            connection_timeout: config.connection_timeout,
            props: config.props,
            bgd_id: config.bgd_id,
            log_tag,
            monitoring_connect_fn: config.monitoring_connect_fn,
            core_services: config.core_services,
            topology_provider: Mutex::new(None),
        };

        Ok(Self {
            state: Arc::new(state),
            task_handle: Mutex::new(None),
        })
    }

    /// Spawn the monitoring loop. Errors if a run is already in flight.
    ///
    /// A monitor that has been stopped may be started again: each run gets its own
    /// cancellation token, so the token cancelled by the previous `stop` cannot
    /// terminate the new loop.
    pub fn start(&self) -> Result<(), BlueGreenMonitorError> {
        if self
            .state
            .running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(BlueGreenMonitorError::AlreadyStarted);
        }

        let cancel = CancellationToken::new();
        *self.state.cancel_token.lock() = cancel.clone();
        let generation = self.state.run_generation.fetch_add(1, Ordering::AcqRel) + 1;

        let state = Arc::clone(&self.state);

        let handle = tokio::spawn(async move {
            monitor_loop(state, cancel, generation).await;
        });

        *self.task_handle.lock() = Some(handle);

        Ok(())
    }

    /// Cancel the monitor's loop without awaiting full shutdown.
    /// After this call, the monitor will not invoke `prepare_status` again.
    /// Call `stop()` afterward to await task cleanup and close connections.
    pub fn cancel(&self) {
        self.state.cancel_token.lock().cancel();
    }

    pub async fn stop(&self) {
        let generation = self.state.run_generation.load(Ordering::Acquire);
        self.state.cancel_token.lock().cancel();

        let handle = {
            let mut task_handle = self.task_handle.lock();
            task_handle.take()
        };

        if let Some(handle) = handle {
            let abort_handle = handle.abort_handle();
            let timeout_duration = self.state.shutdown_timeout;
            if tokio::time::timeout(timeout_duration, handle)
                .await
                .is_err()
            {
                abort_handle.abort();
            }
        }

        // Only the run this call cancelled may clear the flag. The loop clears it on a
        // clean exit before this await wakes, so a `start` in that gap can already have
        // a replacement polling — and clearing the flag then would report it as stopped.
        // On the abort path the loop never cleared it, so no `start` can have intervened
        // and this remains the only thing that clears the flag.
        if self.state.run_generation.load(Ordering::Acquire) == generation {
            self.state.running.store(false, Ordering::Release);
        }
    }

    pub fn is_running(&self) -> bool {
        self.state.running.load(Ordering::Acquire)
    }

    pub fn set_interval_rate(&self, rate: IntervalRate) {
        self.state
            .interval_rate
            .store(rate as u8, Ordering::Release);
        self.state.notify.notify_one();
    }

    pub fn reset_collected_data(&self) {
        self.state.baseline_ip_map.lock().clear();
        self.state.baseline_topology.lock().clear();
        self.state.tracked_hostnames.lock().clear();
        *self.state.writer_host.lock() = None;
        self.state
            .all_start_topology_ip_changed
            .store(false, Ordering::Release);
        self.state
            .all_start_topology_endpoints_removed
            .store(false, Ordering::Release);
        self.state
            .all_topology_changed
            .store(false, Ordering::Release);

        // Stop and discard the topology provider so it's recreated fresh next cycle
        let provider = self.state.topology_provider.lock().take();
        if let Some(provider) = provider {
            provider.stop_monitor();
        }
    }

    pub fn set_collect_ip_addresses(&self, enabled: bool) {
        self.state
            .collect_ip_addresses
            .store(enabled, Ordering::Release);
    }

    pub fn set_collect_topology(&self, enabled: bool) {
        self.state
            .collect_topology
            .store(enabled, Ordering::Release);
    }

    pub fn set_use_ip_address(&self, enabled: bool) {
        self.state.use_ip_address.store(enabled, Ordering::Release);
    }
}

/// Cancels the monitoring loop when the last handle to this monitor goes away.
///
/// The loop task holds its own `Arc<MonitorState>`, so once the owning provider is
/// gone nothing else can reach it. Without this the loop would keep polling — and
/// keep reopening status connections — for the lifetime of the process. The loop
/// observes cancellation at the top of its next cycle and at its delay, so a monitor
/// waiting on a status query takes until that query's timeout to exit.
impl Drop for BlueGreenStatusMonitor {
    fn drop(&mut self) {
        self.state.cancel_token.lock().cancel();
    }
}

/// Read-side accessors for the settings the status provider applies per phase.
/// Only the provider writes them, so outside tests there is nothing to read them for.
#[cfg(test)]
impl BlueGreenStatusMonitor {
    pub(crate) fn interval_rate(&self) -> IntervalRate {
        IntervalRate::try_from(self.state.interval_rate.load(Ordering::Acquire))
            .unwrap_or(IntervalRate::Baseline)
    }

    pub(crate) fn collects_ip_addresses(&self) -> bool {
        self.state.collect_ip_addresses.load(Ordering::Acquire)
    }

    pub(crate) fn collects_topology(&self) -> bool {
        self.state.collect_topology.load(Ordering::Acquire)
    }

    pub(crate) fn uses_ip_address(&self) -> bool {
        self.state.use_ip_address.load(Ordering::Acquire)
    }

    pub(crate) fn baseline_ip_map_len(&self) -> usize {
        self.state.baseline_ip_map.lock().len()
    }
}

#[allow(dead_code)]
const _: () = {
    fn assert_send_sync<T: Send + Sync>() {}
    fn check() {
        assert_send_sync::<BlueGreenStatusMonitor>();
    }
};

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use proptest::prelude::*;

    use std::sync::Arc;

    use parking_lot::Mutex;

    use super::super::tests::{
        RecordedAttempt, counting_monitor_config, noop_monitor_config, recording_connect_fn,
    };
    use super::super::types::{BlueGreenRole, IntervalRate};
    use super::{BlueGreenStatusMonitor, try_connect_to_all_instances};
    use crate::host_info::{HostSpec, HostSpecBuilder};

    fn source_monitor() -> BlueGreenStatusMonitor {
        BlueGreenStatusMonitor::new(noop_monitor_config(BlueGreenRole::Source)).unwrap()
    }

    const BG_ENDPOINT: &str = "bg.cluster-xyz.us-east-2.rds.amazonaws.com";

    fn host(name: &str) -> HostSpec {
        HostSpecBuilder::new()
            .host(name)
            .port(5432)
            .build()
            .unwrap()
    }

    /// Runs the parallel racer against two addresses resolved from `endpoint`,
    /// returning what each attempt was asked to dial and to sign a token for.
    async fn race_against_two_ips(endpoint: &str) -> Vec<RecordedAttempt> {
        let seen = Arc::new(Mutex::new(Vec::new()));

        let mut config = noop_monitor_config(BlueGreenRole::Source);
        config.connection_provider = recording_connect_fn(Arc::clone(&seen));
        let monitor = BlueGreenStatusMonitor::new(config).unwrap();

        let candidates: HashSet<IpAddr> = [
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)),
        ]
        .into_iter()
        .collect();

        let winner = try_connect_to_all_instances(
            &monitor.state,
            &host(endpoint),
            &candidates,
            Duration::from_secs(1),
        )
        .await;
        assert!(winner.is_none(), "every attempt was set up to fail");

        let seen = seen.lock().clone();
        assert_eq!(seen.len(), 2, "both candidates should be attempted");
        seen
    }

    #[tokio::test]
    async fn parallel_ip_attempts_name_the_endpoint_as_the_token_host() {
        for (dialed, iam_host) in race_against_two_ips(BG_ENDPOINT).await {
            assert!(
                dialed.starts_with("10.0.0."),
                "should dial the address, got {dialed}"
            );
            assert_eq!(
                iam_host.as_deref(),
                Some(BG_ENDPOINT),
                "the token host should be the endpoint the addresses came from"
            );
        }
    }

    #[tokio::test]
    async fn an_address_endpoint_names_no_token_host() {
        for (_, iam_host) in race_against_two_ips("10.0.0.9").await {
            assert_eq!(
                iam_host, None,
                "an endpoint that is itself an address has no name to offer"
            );
        }
    }

    /// Consume any permit already stored on the notify, so a later wait observes only
    /// wakes issued after this point.
    async fn drain_notify(monitor: &BlueGreenStatusMonitor) {
        let _ =
            tokio::time::timeout(Duration::from_millis(50), monitor.state.notify.notified()).await;
    }

    #[tokio::test]
    async fn set_interval_rate_stores_the_requested_rate() {
        let monitor = source_monitor();

        for rate in [
            IntervalRate::High,
            IntervalRate::Increased,
            IntervalRate::Baseline,
        ] {
            monitor.set_interval_rate(rate);
            assert_eq!(monitor.interval_rate(), rate);
        }
    }

    // The rate is applied by waking the loop out of its current delay, and a `Notify`
    // with no waiter parked stores the permit rather than dropping it. Waking on every
    // call is therefore deliberate: a redundant wake costs one early re-read of an
    // unchanged rate, whereas skipping one would leave the loop sleeping at the old
    // interval until its delay expired on its own.
    #[tokio::test]
    async fn setting_a_rate_wakes_the_loop_even_when_it_is_unchanged() {
        let monitor = source_monitor();

        monitor.set_interval_rate(IntervalRate::Baseline);
        drain_notify(&monitor).await;

        monitor.set_interval_rate(IntervalRate::Baseline);

        tokio::time::timeout(Duration::from_millis(50), monitor.state.notify.notified())
            .await
            .expect("an unchanged rate must still wake the loop");
    }

    // Every field `reset_collected_data` touches is populated first, so dropping any one
    // of the clears fails here. The one effect not covered is the `topology_provider`
    // teardown: populating it needs a live `RdsHostListProvider`, and asserting it is
    // `None` on a monitor that never had one would pass whether or not reset takes it.
    #[tokio::test]
    async fn reset_collected_data_clears_every_field_it_owns() {
        let monitor = source_monitor();
        let state = &monitor.state;

        state
            .baseline_ip_map
            .lock()
            .insert("host0".to_string(), IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        state.baseline_topology.lock().insert("node0".to_string());
        state
            .tracked_hostnames
            .lock()
            .insert("tracked0".to_string());
        *state.writer_host.lock() = Some("writer0".to_string());
        state
            .all_start_topology_ip_changed
            .store(true, Ordering::Release);
        state
            .all_start_topology_endpoints_removed
            .store(true, Ordering::Release);
        state.all_topology_changed.store(true, Ordering::Release);

        monitor.reset_collected_data();

        assert!(state.baseline_ip_map.lock().is_empty(), "baseline_ip_map");
        assert!(
            state.baseline_topology.lock().is_empty(),
            "baseline_topology"
        );
        assert!(
            state.tracked_hostnames.lock().is_empty(),
            "tracked_hostnames"
        );
        assert!(state.writer_host.lock().is_none(), "writer_host");
        assert!(
            !state.all_start_topology_ip_changed.load(Ordering::Acquire),
            "all_start_topology_ip_changed"
        );
        assert!(
            !state
                .all_start_topology_endpoints_removed
                .load(Ordering::Acquire),
            "all_start_topology_endpoints_removed"
        );
        assert!(
            !state.all_topology_changed.load(Ordering::Acquire),
            "all_topology_changed"
        );
    }

    #[tokio::test]
    async fn prop_status_provider_invoked_every_cycle() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicUsize;
        use std::time::Duration;

        use super::super::types::BlueGreenRole;
        use super::BlueGreenStatusMonitor;

        let count = Arc::new(AtomicUsize::new(0));
        let config = counting_monitor_config(BlueGreenRole::Source, Arc::clone(&count));

        let monitor = BlueGreenStatusMonitor::new(config).unwrap();
        monitor.start().unwrap();

        // Wait enough time for multiple cycles (100ms interval × ~5 cycles = ~500ms)
        tokio::time::sleep(Duration::from_millis(550)).await;

        monitor.stop().await;

        let invocations = count.load(Ordering::SeqCst);
        assert!(
            invocations >= 3,
            "Expected at least 3 status provider invocations, got {invocations}"
        );
        // Each cycle should invoke the provider exactly once, so after ~5 intervals
        // we expect roughly 5 invocations (with some tolerance for timing).
        assert!(
            invocations <= 7,
            "Expected at most 7 invocations for ~5 cycles, got {invocations}"
        );
    }

    #[tokio::test]
    async fn prop_concurrent_rate_writes_produce_valid_value() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicU8;

        for _ in 0..100 {
            let rate = Arc::new(AtomicU8::new(0));
            let mut handles = Vec::new();

            for val in 0u8..3 {
                let rate_clone = Arc::clone(&rate);
                handles.push(tokio::spawn(async move {
                    rate_clone.store(val, Ordering::Release);
                }));
            }

            for handle in handles {
                handle.await.unwrap();
            }

            let final_val = rate.load(Ordering::Acquire);
            assert!(
                final_val < 3,
                "Stored value {final_val} is not a valid IntervalRate discriminant"
            );
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_baseline_re_established_after_reset(
            num_hosts in 1usize..5,
        ) {
            use std::net::Ipv4Addr;
            use super::super::dns;
            use super::super::topology;

            let empty_baseline: HashMap<String, IpAddr> = HashMap::new();

            let new_resolution: HashMap<String, Option<IpAddr>> = (0..num_hosts)
                .map(|i| (format!("host{i}"), Some(IpAddr::V4(Ipv4Addr::new(192, 168, 1, i as u8)))))
                .collect();

            let new_baseline = dns::establish_baseline_ip_map(&empty_baseline, &new_resolution, false);
            prop_assert!(new_baseline.is_some(), "New baseline should be established after reset");
            prop_assert_eq!(new_baseline.unwrap().len(), num_hosts);

            let empty_topo_baseline: HashSet<String> = HashSet::new();
            let current_topo: HashSet<String> = (0..num_hosts)
                .map(|i| format!("node{i}"))
                .collect();

            let new_topo_baseline = topology::establish_baseline_topology(&empty_topo_baseline, &current_topo, false);
            prop_assert!(new_topo_baseline.is_some(), "New topology baseline should be established after reset");
            prop_assert_eq!(new_topo_baseline.unwrap().len(), num_hosts);
        }
    }

    #[tokio::test]
    async fn test_concurrent_access_no_panics() {
        use std::sync::Arc;

        use super::super::types::BlueGreenRole;
        use super::BlueGreenStatusMonitor;

        let config = noop_monitor_config(BlueGreenRole::Source);

        let monitor = Arc::new(BlueGreenStatusMonitor::new(config).unwrap());
        let mut handles = Vec::new();

        for i in 0..10 {
            let m = Arc::clone(&monitor);
            handles.push(tokio::spawn(async move {
                let rate = IntervalRate::try_from(i % 3).unwrap();
                m.set_interval_rate(rate);
            }));
        }

        for _ in 0..5 {
            let m = Arc::clone(&monitor);
            handles.push(tokio::spawn(async move {
                m.reset_collected_data();
            }));
        }

        for _ in 0..5 {
            let m = Arc::clone(&monitor);
            handles.push(tokio::spawn(async move {
                let _ = m.is_running();
            }));
        }

        for handle in handles {
            handle.await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_concurrent_access_while_running_no_panics() {
        use std::sync::Arc;

        use super::super::types::BlueGreenRole;
        use super::BlueGreenStatusMonitor;

        let config = noop_monitor_config(BlueGreenRole::Source);

        let monitor = Arc::new(BlueGreenStatusMonitor::new(config).unwrap());
        monitor.start().unwrap();

        let mut handles = Vec::new();

        for i in 0..10 {
            let m = Arc::clone(&monitor);
            handles.push(tokio::spawn(async move {
                let rate = IntervalRate::try_from(i % 3).unwrap();
                m.set_interval_rate(rate);
            }));
        }

        for _ in 0..5 {
            let m = Arc::clone(&monitor);
            handles.push(tokio::spawn(async move {
                m.reset_collected_data();
            }));
        }

        for _ in 0..5 {
            let m = Arc::clone(&monitor);
            handles.push(tokio::spawn(async move {
                let _ = m.is_running();
            }));
        }

        for handle in handles {
            handle.await.unwrap();
        }

        monitor.stop().await;
    }
}
