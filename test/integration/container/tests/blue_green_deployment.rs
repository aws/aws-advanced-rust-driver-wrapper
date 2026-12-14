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

//! Blue/Green Deployment integration tests.
//!
//! Connects to a real RDS Aurora or Multi-AZ Instance cluster that has a
//! blue/green deployment configured. Spawns concurrent monitoring tasks,
//! triggers a switchover via the RDS API, and validates that the wrapper
//! handles the transition correctly (suspends during switchover, resumes after).
//!
//! Host/container-driven: requires `TEST_ENV_INFO_JSON` with the
//! `BLUE_GREEN_DEPLOYMENT` feature and a valid `blueGreenDeploymentId`.
//!
//! NOTE: This test requires manual verification of the timing tables in the
//! logs to fully validate proper B/G behavior. The automated assertions check:
//! - No rollback occurred
//! - Switchover reached COMPLETED phase
//! - No wrapper failures after switchover completed
//!
//! The timing tables show phase transitions and operation latencies that a
//! human reviewer should verify are within expected bounds.

// TODO: The green node rename is not timed independently. Timing it needs a token bound to a
//   specific hostname and a connect to the node by IP, so the token starts or stops
//   authenticating at the instant of the rename. The IAM database user this needs exists only
//   in the `test-bgd-aurora-sqlx-mysql-auth` cell; the other cells authenticate with a
//   password. The rename is still detected by the status provider; only the timing is missing.

mod common;

use std::future::Future;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use aws_advanced_rust_wrapper_core::core_services_container::CoreServicesContainer;
use aws_advanced_rust_wrapper_core::monitoring::blue_green::BlueGreenPhase;
use aws_advanced_rust_wrapper_core::plugins::blue_green_plugin::BGD_ID;
use aws_advanced_rust_wrapper_sqlx_mysql::AwsMySqlConnection;
use aws_advanced_rust_wrapper_sqlx_postgres::{App, AwsPgConnection};
use aws_advanced_rust_wrapper_tokio_postgres::AwsGenericClient;
use aws_rust_integration_tests::aurora_util::build_rds_client;
use aws_rust_integration_tests::{
    BgAuth, BgAuthMode, DatabaseEngine, DatabaseEngineDeployment, RDS_CA_BUNDLE, Target,
    TestDriver, TestEnvironmentFeatures, allowed_drivers, bg_auth_mode, bg_conn_str_with_auth,
    iam_username, require_deployment_any, require_feature, tokio_conn_str,
};
use aws_sdk_rds::Client as RdsClient;
use tokio::net::lookup_host;
use tokio::sync::Barrier;
use tokio::task::JoinSet;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

// ═══════════════════════════════════════════════════════════════════════════════
// Result structures
// ═══════════════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone)]
struct TimeHolder {
    start_time: Instant,
    end_time: Instant,
    error: Option<String>,
}

impl TimeHolder {
    fn duration_ms(&self) -> u128 {
        self.end_time.duration_since(self.start_time).as_millis()
    }
}

/// One wrapper connection attempt, recording which server it actually reached.
#[derive(Debug, Clone)]
struct HostVerification {
    /// Offset from test start.
    offset_ms: u128,
    /// The endpoint that was asked for, which may be a cluster or an instance endpoint.
    /// The two are routed by separate logic during switchover, so failures must be
    /// attributable to one or the other.
    endpoint: String,
    connected_host: Option<String>,
    connected_to_blue: bool,
    error: Option<String>,
}

/// The single query issued on a connection that was opened before the switchover and then
/// left untouched until it finished. Nothing else in the run exercises that state.
#[derive(Debug, Clone)]
struct IdleProbe {
    /// Offset from test start at which the query was issued.
    offset_ms: u128,
    error: Option<String>,
}

/// One attempt to open a fresh wrapper connection to a green endpoint.
#[derive(Debug, Clone)]
struct GreenConnectAttempt {
    /// Offset from test start at which the attempt began.
    offset_ms: u128,
    /// Offset from test start at which the attempt finished.
    end_offset_ms: u128,
    host: String,
    error: Option<String>,
}

/// An instance endpoint belonging to one side of the deployment.
#[derive(Debug, Clone)]
struct DeploymentEndpoint {
    host: String,
    port: u16,
    is_writer: bool,
}

/// Which side of the deployment to resolve endpoints for. The environment info does not
/// reliably populate instance endpoints, so both sides are resolved through the RDS API.
#[derive(Debug, Clone, Copy)]
enum DeploymentSide {
    Blue,
    Green,
}

/// Which side of the deployment a row of the status query describes.
///
/// Every node's status query returns rows for both sides, so the side a row describes is
/// independent of the connection that read it. Keeping them apart matters: completion is
/// only meaningful on the green side, and the two sides reach a given status at different
/// times.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatusRole {
    Blue,
    Green,
    /// The role column held something outside the known mapping, or the row did not carry
    /// one. Recorded so the transition is still reported, but never used as an anchor.
    Unknown,
}

impl StatusRole {
    /// Map the `role` column onto a side. The version column selects the mapping; only
    /// `1.0` is defined so far.
    fn parse(role: Option<&str>, version: Option<&str>) -> Self {
        if version.is_some_and(|version| version != "1.0") {
            return Self::Unknown;
        }
        match role.map(str::to_ascii_uppercase).as_deref() {
            Some("BLUE_GREEN_DEPLOYMENT_SOURCE") => Self::Blue,
            Some("BLUE_GREEN_DEPLOYMENT_TARGET") => Self::Green,
            _ => Self::Unknown,
        }
    }
}

/// One status transition, as first seen by one node's status query.
#[derive(Debug, Clone)]
struct StatusObservation {
    /// The node whose connection reported it. Kept for the per-node timing tables.
    observed_on: String,
    role: StatusRole,
    status: String,
    offset_ms: u128,
}

#[derive(Debug, Default)]
struct BlueGreenResults {
    /// When the B/G switchover was triggered via API.
    bg_trigger_time: AtomicU64,
    /// When the direct (non-wrapper) blue connection dropped.
    direct_blue_lost_connection_ms: AtomicU64,
    /// When the direct idle blue connection reported isClosed.
    direct_blue_idle_lost_connection_ms: AtomicU64,

    /// Blue DNS changed IP.
    dns_instance_changed_ms: parking_lot::Mutex<Vec<(String, Option<u64>)>>,
    dns_green_removed_ms: parking_lot::Mutex<Vec<(String, Option<u64>)>>,
    green_wrapper_execute_times: parking_lot::Mutex<Vec<TimeHolder>>,
    green_wrapper_lost_connection_ms: parking_lot::Mutex<Vec<(String, Option<u64>)>>,
    /// Every status transition observed, from every node, tagged with the side of the
    /// deployment the row described.
    status_observations: parking_lot::Mutex<Vec<StatusObservation>>,
    /// Wrapper connection times (offset_ms, duration_ms, error).
    wrapper_connect_times: parking_lot::Mutex<Vec<TimeHolder>>,
    /// Wrapper pre-switchover execute times.
    wrapper_pre_switchover_execute_times: parking_lot::Mutex<Vec<TimeHolder>>,
    /// Wrapper post-switchover execute times.
    wrapper_post_switchover_execute_times: parking_lot::Mutex<Vec<TimeHolder>>,
    /// Whether switchover completed (seen COMPLETED phase or SWITCHOVER_COMPLETED in topology).
    switchover_completed: AtomicBool,
    switchover_completed_ms: AtomicU64,
    /// Which server each wrapper connection actually reached.
    host_verifications: parking_lot::Mutex<Vec<HostVerification>>,
    /// Outcome of the first query issued on a wrapper connection that stayed idle across
    /// the switchover. `None` until that query runs.
    idle_blue_probe: parking_lot::Mutex<Option<IdleProbe>>,
    /// Each attempt to open a fresh wrapper connection to a green endpoint.
    green_connect_attempts: parking_lot::Mutex<Vec<GreenConnectAttempt>>,
    rollback_details: parking_lot::Mutex<Option<String>>,
    /// Highest phase the wrapper itself ever published. If this never reaches the
    /// switchover phase the plugin applied no routing, and any movement of connections
    /// was caused by DNS alone rather than by the wrapper.
    wrapper_highest_phase: parking_lot::Mutex<Option<BlueGreenPhase>>,
}

impl BlueGreenResults {
    /// Record the first sighting of a `(node, role, status)` triple, returning whether it
    /// was new. Only the first is kept, so a status that persists across polls yields one
    /// transition rather than one per poll.
    fn record_status(
        &self,
        observed_on: &str,
        role: StatusRole,
        status: &str,
        offset_ms: u128,
    ) -> bool {
        let mut observations = self.status_observations.lock();
        if observations
            .iter()
            .any(|o| o.observed_on == observed_on && o.role == role && o.status == status)
        {
            return false;
        }
        observations.push(StatusObservation {
            observed_on: observed_on.to_string(),
            role,
            status: status.to_string(),
            offset_ms,
        });
        true
    }

    /// Earliest point at which any node reported a status containing `needle`.
    ///
    /// Used for the start of the switchover, where the earliest sighting is the
    /// conservative choice: anything before it predates the transition on every node.
    fn earliest_status(&self, needle: &str) -> Option<u128> {
        self.matching_status(needle).min()
    }

    /// Latest point at which any node reported a status containing `needle`.
    ///
    /// Used for the switchover becoming active, where the latest sighting is the
    /// conservative choice: after it, every node agrees the transition has happened, so a
    /// connection landing on the old server cannot be excused by a node lagging behind.
    fn latest_status(&self, needle: &str) -> Option<u128> {
        self.matching_status(needle).max()
    }

    fn matching_status(&self, needle: &str) -> impl Iterator<Item = u128> + use<> {
        self.status_observations
            .lock()
            .iter()
            .filter(|o| o.status.contains(needle))
            .map(|o| o.offset_ms)
            .collect::<Vec<_>>()
            .into_iter()
    }

    /// Mark the switchover complete, keeping the first offset at which it was seen.
    ///
    /// Both the status query and the RDS API can be the first to notice, and the recorded
    /// offset is the boundary the post-switchover assertions measure against, so the two
    /// must never disagree about whether it exists.
    fn mark_switchover_completed(&self, offset_ms: u128) {
        if !self.switchover_completed.swap(true, Ordering::AcqRel) {
            self.switchover_completed_ms
                .store(offset_ms as u64, Ordering::Release);
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Test entry point
// ═══════════════════════════════════════════════════════════════════════════════

/// Owned form of [`BgAuth`], which borrows its values.
#[derive(Debug)]
enum BgAuthChoice {
    Password,
    Iam { user: String, region: String },
}

impl BgAuthChoice {
    fn as_auth(&self) -> BgAuth<'_> {
        match self {
            BgAuthChoice::Password => BgAuth::Password,
            BgAuthChoice::Iam { user, region } => BgAuth::Iam { user, region },
        }
    }
}

/// This run's authentication mode. A static because six independent tasks build
/// connection strings and none of them sees the environment info.
static AUTH: std::sync::OnceLock<BgAuthChoice> = std::sync::OnceLock::new();

/// Connection URL for `target` using this run's authentication mode.
fn bg_url(driver: TestDriver, target: &Target) -> String {
    let auth = AUTH
        .get()
        .expect("the authentication mode is resolved before any connection");
    bg_conn_str_with_auth(driver, target, auth.as_auth())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_blue_green_switchover() {
    common::init_logging();
    let info = common::env_info();

    // Gate: only run for B/G-enabled environments on Aurora or Multi-AZ Instance.
    if require_feature(&info, TestEnvironmentFeatures::BlueGreenDeployment).skip_logged() {
        return;
    }
    if require_deployment_any(
        &info,
        &[
            DatabaseEngineDeployment::Aurora,
            DatabaseEngineDeployment::RdsMultiAzInstance,
        ],
    )
    .skip_logged()
    {
        return;
    }

    // The driver comes from the environment: the host enables exactly one per B/G cell
    // via the SKIP_*_DRIVER_TESTS features. More than one is a host misconfiguration —
    // fail loudly rather than silently testing an arbitrary driver.
    let driver = match allowed_drivers(&info).as_slice() {
        [driver] => *driver,
        [] => {
            log::info!(
                "[skip] no driver enabled for engine {:?}",
                info.request.engine
            );
            return;
        }
        drivers => panic!(
            "B/G requires exactly one enabled driver, but this environment enables {drivers:?}"
        ),
    };

    // `iam` without the IAM feature is a host misconfiguration: there is no IAM database
    // user, so fail rather than silently pass with a password.
    let auth = match bg_auth_mode() {
        BgAuthMode::Password => BgAuthChoice::Password,
        BgAuthMode::Iam => {
            assert!(
                info.has_feature(TestEnvironmentFeatures::Iam),
                "BG_AUTH_MODE=iam needs an environment carrying the IAM feature"
            );
            BgAuthChoice::Iam {
                user: iam_username(&info),
                region: info
                    .region
                    .clone()
                    .expect("region is required when the IAM feature is enabled"),
            }
        }
    };
    log::info!("[BlueGreen] authenticating with {auth:?}");
    AUTH.set(auth)
        .expect("the authentication mode is resolved once per run");

    let bg_id = info
        .blue_green_deployment_id
        .as_deref()
        .expect("blueGreenDeploymentId required for B/G tests");
    let region = info
        .region
        .as_deref()
        .expect("region required for B/G tests");

    log::info!("=== Blue/Green Deployment Switchover Test ===");
    log::info!("B/G Deployment ID: {bg_id}");
    log::info!("Region: {region}");
    log::info!("Engine: {:?}", info.request.engine);
    log::info!("Deployment: {:?}", info.request.deployment);
    log::info!("Driver: {:?}", driver);

    let target = Target::from_env_info(&info).expect("resolve target");
    log::info!("Target: {}:{}/{}", target.host, target.port, target.dbname);

    // Build the RDS client for triggering switchover.
    let rds_client = build_rds_client(&info).await;

    // One App for the whole run, shared by every wrapper connection.
    let bg_app = Arc::new(BgApp::new(driver));

    // Instance endpoints come from the RDS API rather than the environment info, because
    // the latter does not reliably populate them and silently monitoring nothing is worse
    // than failing.
    let blue_endpoints = discover_endpoints(
        &rds_client,
        bg_id,
        info.request.deployment,
        target.port,
        DeploymentSide::Blue,
    )
    .await;
    for endpoint in &blue_endpoints {
        log::info!(
            "[BlueDiscovery] Blue endpoint: {} (writer={})",
            endpoint.host,
            endpoint.is_writer
        );
    }

    let green_endpoints = discover_endpoints(
        &rds_client,
        bg_id,
        info.request.deployment,
        target.port,
        DeploymentSide::Green,
    )
    .await;
    if green_endpoints.is_empty() {
        log::warn!(
            "[GreenDiscovery] No green endpoints discovered — green-side monitoring will be skipped"
        );
    } else {
        for endpoint in &green_endpoints {
            log::info!(
                "[GreenDiscovery] Green endpoint: {}:{}",
                endpoint.host,
                endpoint.port
            );
        }
    }

    // Host verification covers the cluster endpoint and the writer instance endpoint. The
    // two kinds are routed by separate logic during switchover — the cluster endpoint is
    // repointed by DNS while instance endpoints are reassigned to different servers — so
    // verifying only one kind leaves the other's routing unexercised.
    //
    // Reader instance endpoints are excluded deliberately. Verification compares the server
    // a connection reached against the server the same endpoint reached at baseline, and the
    // plugin chain used here routes every request to the writer. A reader endpoint therefore
    // reaches the reader once, before topology is known, and the writer from then on, so its
    // samples describe the routing of the chain rather than of the switchover.
    let mut verification_endpoints: Vec<(String, u16)> = vec![(target.host.clone(), target.port)];
    for endpoint in &blue_endpoints {
        if endpoint.is_writer && endpoint.host != target.host {
            verification_endpoints.push((endpoint.host.clone(), endpoint.port));
        }
    }
    log::info!(
        "Host verification endpoints: {:?}",
        verification_endpoints
            .iter()
            .map(|(host, _)| host.as_str())
            .collect::<Vec<_>>()
    );

    let results = Arc::new(BlueGreenResults::default());
    let cancel = CancellationToken::new();
    let test_start = Instant::now();

    // Number of tasks that must be ready before we begin. Every task below waits on the
    // barrier exactly once, including on its early-return paths; a count that does not
    // match the number spawned deadlocks until the switchover timeout instead of failing.
    // Tasks: wrapper_execute, wrapper_new_conn, idle_blue, host_verification,
    //        direct_connectivity, direct_idle, dns_monitor, topology_monitor,
    //        switchover_trigger, green_topology_monitor, green_wrapper_connectivity,
    //        green_new_connection, green_dns_monitor, rollback_detection
    let task_count = 14;
    let ctx = TaskContext {
        barrier: Arc::new(Barrier::new(task_count)),
        cancel: cancel.clone(),
        results: Arc::clone(&results),
        test_start,
    };

    // Green connection strings are built here because this is the only scope holding both
    // the driver and the base target.
    let green_connect_targets: Vec<(String, String)> = green_endpoints
        .iter()
        .map(|endpoint| {
            let mut green_target = target.clone();
            green_target.host = endpoint.host.clone();
            green_target.port = endpoint.port;
            (endpoint.host.clone(), bg_url(driver, &green_target))
        })
        .collect();

    let handles = vec![
        // Wrapper blue executing connectivity (sleep query in a loop).
        tokio::spawn(wrapper_blue_execute_task(
            driver,
            Arc::clone(&bg_app),
            target.clone(),
            ctx.clone(),
        )),
        // Wrapper blue new-connection monitoring.
        tokio::spawn(wrapper_blue_new_connection_task(
            driver,
            Arc::clone(&bg_app),
            target.clone(),
            ctx.clone(),
        )),
        // Idle wrapper connection on blue — observes the stale-connection drop.
        tokio::spawn(idle_blue_connection_task(
            driver,
            Arc::clone(&bg_app),
            target.clone(),
            ctx.clone(),
        )),
        // Host verification — proves the plugin stops routing to old blue.
        tokio::spawn(host_verification_task(
            driver,
            Arc::clone(&bg_app),
            verification_endpoints,
            target.clone(),
            ctx.clone(),
        )),
        // Direct blue connectivity (SELECT 1 loop, no wrapper) — PG only.
        tokio::spawn(direct_blue_connectivity_task(
            info.request.engine,
            target.clone(),
            ctx.clone(),
        )),
        // Direct blue idle connectivity (open connection, poll is_closed) — PG only.
        tokio::spawn(direct_blue_idle_task(
            info.request.engine,
            target.clone(),
            ctx.clone(),
        )),
        // Blue DNS monitoring.
        tokio::spawn(dns_monitor_task(blue_endpoints.clone(), ctx.clone())),
        // Rollback detection, off the phase the wrapper itself publishes.
        tokio::spawn(rollback_detection_task(
            Arc::clone(&bg_app),
            BGD_ID.default_value.unwrap_or("1").to_string(),
            ctx.clone(),
        )),
        tokio::spawn(green_topology_monitor_task(
            info.request.engine,
            green_endpoints.clone(),
            target.clone(),
            info.request.deployment,
            ctx.clone(),
        )),
        tokio::spawn(green_wrapper_connectivity_task(
            driver,
            Arc::clone(&bg_app),
            green_endpoints.clone(),
            target.clone(),
            ctx.clone(),
        )),
        tokio::spawn(green_new_connection_task(
            Arc::clone(&bg_app),
            green_connect_targets,
            ctx.clone(),
        )),
        tokio::spawn(green_dns_monitor_task(green_endpoints.clone(), ctx.clone())),
        // Topology/status monitoring.
        tokio::spawn(topology_monitor_task(
            info.request.engine,
            target.clone(),
            info.request.deployment,
            ctx.clone(),
        )),
        // Switchover trigger (waits 30s after the barrier, then triggers switchover).
        tokio::spawn(switchover_trigger_task(
            rds_client,
            bg_id.to_string(),
            ctx.clone(),
        )),
    ];

    // The barrier admits exactly `task_count` tasks, so a miscount parks every one of them
    // there forever. Fail here instead, where the cause is obvious.
    assert_eq!(
        task_count,
        handles.len(),
        "the barrier is sized for {task_count} tasks but {} were spawned",
        handles.len()
    );

    log::info!(
        "All {} tasks spawned, waiting for completion...",
        task_count
    );

    // Wait up to 6 minutes for the switchover to complete, then observe for 3 more minutes.
    let switchover_timeout = Duration::from_secs(360);
    let observation_period = Duration::from_secs(180);

    // Wait for switchover_completed or timeout.
    let deadline = Instant::now() + switchover_timeout;
    loop {
        if results.switchover_completed.load(Ordering::Acquire) {
            log::info!("Switchover completed detected. Starting observation period...");
            break;
        }
        if Instant::now() >= deadline {
            log::warn!("Switchover did not complete within timeout. Proceeding with assertions.");
            break;
        }
        sleep(Duration::from_secs(2)).await;
    }

    // Observation period: let monitoring tasks continue to collect post-switchover data.
    sleep(observation_period).await;

    // Signal all tasks to stop.
    log::info!("Stopping all monitoring tasks...");
    cancel.cancel();
    sleep(Duration::from_secs(5)).await;

    // Collect any panics from tasks.
    let mut task_errors = Vec::new();
    for (i, handle) in handles.into_iter().enumerate() {
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => task_errors.push(format!("Task {i} error: {e}")),
            Err(e) => task_errors.push(format!("Task {i} panicked: {e}")),
        }
    }

    // Print metrics.
    print_metrics(&results, test_start);

    // Assertions.
    if !task_errors.is_empty() {
        for err in &task_errors {
            log::error!("{err}");
        }
        panic!("Unhandled task errors:\n{}", task_errors.join("\n"));
    }

    assert_no_rollback(&results);
    assert_wrapper_engaged(&results);
    assert_switchover_was_disruptive(&results);

    assert!(
        results.switchover_completed.load(Ordering::Acquire),
        "Blue/Green switchover did not reach COMPLETED phase"
    );

    // Verify the pre-switchover connection stopped serving the retired cluster.
    assert_blue_connection_was_terminated(&results, test_start);
    assert_idle_blue_connection_was_dropped(&results);

    // Verify the green endpoints accepted connections before the switchover started.
    check_green_endpoints(&results);

    // Verify no wrapper failures after switchover completed.
    assert_no_post_switchover_failures(&results, test_start);

    // Verify the plugin stopped routing to the old blue cluster.
    assert_no_connections_to_old_blue(&results);

    log::info!("=== Blue/Green Deployment Test PASSED ===");
}

// ═══════════════════════════════════════════════════════════════════════════════
// Monitoring tasks
// ═══════════════════════════════════════════════════════════════════════════════

type TaskResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

/// The synchronization and result-collection handles shared by every monitoring task.
///
/// Grouped into one value so that all tasks provably observe the same barrier,
/// cancellation token and time origin, and so their signatures stay readable.
#[derive(Clone)]
struct TaskContext {
    /// Released once every task has finished its setup, so the switchover is triggered
    /// against a fully primed set of monitors.
    barrier: Arc<Barrier>,
    cancel: CancellationToken,
    results: Arc<BlueGreenResults>,
    test_start: Instant,
}

impl TaskContext {
    /// Announce that this task's setup is done, then wait for every other task to reach
    /// the same point.
    async fn sync(&self) {
        self.barrier.wait().await;
    }

    /// Run a task's setup and release the barrier whether or not it succeeded.
    ///
    /// The barrier admits exactly as many tasks as are spawned, so a task that returns
    /// before reaching it strands every other task there: the switchover is never
    /// triggered, and cancelling does not free them because a task parked in
    /// `Barrier::wait` never observes the token. Routing fallible setup through here is
    /// what keeps that from depending on each task remembering to sync on its error
    /// paths.
    async fn setup<T, E>(&self, setup: impl Future<Output = Result<T, E>>) -> Result<T, E> {
        let outcome = setup.await;
        self.sync().await;
        outcome
    }

    fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Milliseconds elapsed since the test started.
    fn offset_ms(&self) -> u128 {
        Instant::now().duration_since(self.test_start).as_millis()
    }
}

/// Wrapper blue execute: connects with B/G plugin, runs a sleep query in a
/// loop, measures hold time and execution duration. Records pre- and
/// post-switchover execute times.
async fn wrapper_blue_execute_task(
    driver: TestDriver,
    app: Arc<BgApp>,
    target: Target,
    ctx: TaskContext,
) -> TaskResult {
    let conn_str = bg_url(driver, &target);
    let sleep_query = bg_sleep_query(driver);

    let mut client = ctx
        .setup(bg_connect(&app, &conn_str))
        .await
        .map_err(|e| format!("[WrapperBlueExecute] Initial connect failed: {e}"))?;
    log::info!("[WrapperBlueExecute] Connection established");
    log::info!("[WrapperBlueExecute] Starting monitoring");

    // Phase 1: Execute until connection dies during switchover.
    while !ctx.is_cancelled() {
        let start = Instant::now();
        let result = bg_query(&mut client, sleep_query).await;
        let end = Instant::now();

        let holder = TimeHolder {
            start_time: start,
            end_time: end,
            error: result.as_ref().err().map(|e| e.to_string()),
        };

        ctx.results
            .wrapper_pre_switchover_execute_times
            .lock()
            .push(holder);

        if let Err(e) = result {
            log::info!(
                "[WrapperBlueExecute] Connection lost at +{}ms: {e}",
                end.duration_since(ctx.test_start).as_millis()
            );
            break;
        }

        sleep(Duration::from_millis(1000)).await;
    }

    log::info!("[WrapperBlueExecute] Starting post-switchover phase (reconnect + execute loop)");

    // Phase 2: Post-switchover — reconnect with retry, then continue executing.
    while !ctx.is_cancelled() {
        // Reconnect if needed.
        if bg_query(&mut client, "SELECT 1").await.is_err() {
            match bg_connect(&app, &conn_str).await {
                Ok(new_client) => {
                    client = new_client;
                    log::info!("[WrapperBlueExecute] Reconnected successfully");
                }
                Err(e) => {
                    log::debug!("[WrapperBlueExecute] Reconnect attempt failed: {e}");
                    sleep(Duration::from_millis(1000)).await;
                    continue;
                }
            }
        }

        // Execute and record timing.
        let start = Instant::now();
        let result = bg_query(&mut client, sleep_query).await;
        let end = Instant::now();

        let holder = TimeHolder {
            start_time: start,
            end_time: end,
            error: result.as_ref().err().map(|e| e.to_string()),
        };

        ctx.results
            .wrapper_post_switchover_execute_times
            .lock()
            .push(holder);

        if result.is_err() {
            log::debug!("[WrapperBlueExecute] Post-switchover query failed, will retry connection");
        }

        sleep(Duration::from_millis(1000)).await;
    }

    log::info!("[WrapperBlueExecute] Task completed");
    Ok(())
}

/// Host verification: repeatedly opens a wrapper connection and asks the server
/// which host it is, comparing against the blue IP captured before the switchover.
/// This is what proves the plugin stops routing to the old blue cluster.
async fn host_verification_task(
    driver: TestDriver,
    app: Arc<BgApp>,
    endpoints: Vec<(String, u16)>,
    target: Target,
    ctx: TaskContext,
) -> TaskResult {
    let hostname_query = bg_hostname_query(driver);

    // Capture each endpoint's original server identity before anything moves. Baselines
    // are per endpoint because different endpoints start on different servers.
    let mut baselines = Vec::new();
    for (host, port) in &endpoints {
        let mut endpoint_target = target.clone();
        endpoint_target.host = host.clone();
        endpoint_target.port = *port;
        let conn_str = bg_url(driver, &endpoint_target);

        match bg_connect(&app, &conn_str).await {
            Ok(mut client) => match bg_query_scalar(&mut client, hostname_query).await {
                Ok(original_blue) => {
                    log::info!("[HostVerification] Original server via {host}: {original_blue:?}");
                    baselines.push((host.clone(), conn_str, original_blue));
                }
                Err(e) => {
                    log::warn!("[HostVerification] Initial host query via {host} failed: {e}")
                }
            },
            Err(e) => log::warn!("[HostVerification] Initial connect via {host} failed: {e}"),
        }
    }

    if baselines.is_empty() {
        ctx.sync().await;
        return Err("[HostVerification] No endpoint could be baselined".into());
    }

    ctx.sync().await;
    log::info!(
        "[HostVerification] Starting monitoring of {} endpoint(s)",
        baselines.len()
    );

    let mut monitors = JoinSet::new();
    for (host, conn_str, original_blue) in baselines {
        let app = Arc::clone(&app);
        let ctx = ctx.clone();
        monitors.spawn(async move {
            while !ctx.is_cancelled() {
                let offset_ms = ctx.offset_ms();

                let record = match bg_connect(&app, &conn_str).await {
                    Ok(mut client) => match bg_query_scalar(&mut client, hostname_query).await {
                        Ok(connected_host) => {
                            let connected_to_blue =
                                connected_host.is_some() && connected_host == original_blue;
                            HostVerification {
                                offset_ms,
                                endpoint: host.clone(),
                                connected_host,
                                connected_to_blue,
                                error: None,
                            }
                        }
                        Err(e) => HostVerification {
                            offset_ms,
                            endpoint: host.clone(),
                            connected_host: None,
                            connected_to_blue: false,
                            error: Some(e.to_string()),
                        },
                    },
                    Err(e) => HostVerification {
                        offset_ms,
                        endpoint: host.clone(),
                        connected_host: None,
                        connected_to_blue: false,
                        error: Some(e.to_string()),
                    },
                };

                ctx.results.host_verifications.lock().push(record);
                sleep(Duration::from_millis(1000)).await;
            }
        });
    }

    while let Some(joined) = monitors.join_next().await {
        joined?;
    }

    log::info!("[HostVerification] Task completed");
    Ok(())
}

/// Wrapper blue new-connection: repeatedly opens fresh wrapper connections,
/// measures connect time (expects longer during switchover due to hold).
async fn wrapper_blue_new_connection_task(
    driver: TestDriver,
    app: Arc<BgApp>,
    target: Target,
    ctx: TaskContext,
) -> TaskResult {
    let conn_str = bg_url(driver, &target);

    ctx.sync().await;
    log::info!("[WrapperBlueNewConn] Starting monitoring");

    while !ctx.is_cancelled() {
        let start = Instant::now();
        let result = bg_connect(&app, &conn_str).await;
        let end = Instant::now();

        let holder = TimeHolder {
            start_time: start,
            end_time: end,
            error: result.as_ref().err().map(|e| e.to_string()),
        };

        if let Err(ref e) = result {
            log::debug!("[WrapperBlueNewConn] Connect error: {e}");
        }

        ctx.results.wrapper_connect_times.lock().push(holder);

        // Drop connection immediately (we only care about connect timing).
        drop(result);
        sleep(Duration::from_millis(2000)).await;
    }

    log::info!("[WrapperBlueNewConn] Task completed");
    Ok(())
}

/// Idle wrapper connection on blue: opens a connection before the switchover, leaves it
/// completely untouched while the switchover runs, then issues one query once the
/// deployment reports completion.
///
/// This is the only deterministic observation of the stale-connection drop. The plugin
/// checks whether a connection predates the switchover at the top of the execute pipeline,
/// before the driver touches the socket, so the check fires regardless of whether the
/// connection is already dead underneath. The executing task cannot see this reliably: it
/// holds a long-running query most of the time, so an in-flight query usually fails on the
/// socket first and its loop exits before reaching the check.
async fn idle_blue_connection_task(
    driver: TestDriver,
    app: Arc<BgApp>,
    target: Target,
    ctx: TaskContext,
) -> TaskResult {
    let conn_str = bg_url(driver, &target);

    let mut client = ctx
        .setup(bg_connect(&app, &conn_str))
        .await
        .map_err(|e| format!("[IdleBlue] Initial connect failed: {e}"))?;
    log::info!("[IdleBlue] Connection established and left idle");

    // Wait for completion without touching the connection. Cancellation ends the run
    // before the switchover finished, which leaves no probe to assert on.
    while !ctx.results.switchover_completed.load(Ordering::Acquire) {
        if ctx.is_cancelled() {
            log::warn!("[IdleBlue] Cancelled before switchover completed; no probe issued");
            return Ok(());
        }
        sleep(Duration::from_secs(1)).await;
    }

    let offset_ms = ctx.offset_ms();
    let result = bg_query(&mut client, "SELECT 1").await;
    let error = result.as_ref().err().map(|e| e.to_string());

    match &error {
        Some(e) => log::info!("[IdleBlue] Probe at +{offset_ms}ms failed as expected: {e}"),
        None => log::warn!(
            "[IdleBlue] Probe at +{offset_ms}ms succeeded — the connection was still serving \
             after switchover completed"
        ),
    }

    *ctx.results.idle_blue_probe.lock() = Some(IdleProbe { offset_ms, error });

    log::info!("[IdleBlue] Task completed");
    Ok(())
}

/// Green new-connection loop: repeatedly opens fresh wrapper connections to each green
/// endpoint and records the outcome.
///
/// Rejection of green endpoints is a connect-path rule, so the existing green task cannot
/// reach it — that one connects once before the barrier and only executes afterwards.
/// Endpoints are passed as `(host, connection string)` pairs built by the caller, which
/// already holds the driver and the base target.
async fn green_new_connection_task(
    app: Arc<BgApp>,
    endpoints: Vec<(String, String)>,
    ctx: TaskContext,
) -> TaskResult {
    if endpoints.is_empty() {
        ctx.sync().await;
        log::info!("[GreenNewConn] Skipped (no green endpoints discovered)");
        return Ok(());
    }

    ctx.sync().await;
    log::info!(
        "[GreenNewConn] Starting monitoring of {} green endpoint(s)",
        endpoints.len()
    );

    let mut monitors = JoinSet::new();
    for (host, conn_str) in endpoints {
        let app = Arc::clone(&app);
        let ctx = ctx.clone();

        monitors.spawn(async move {
            while !ctx.is_cancelled() {
                let offset_ms = ctx.offset_ms();
                let result = bg_connect(&app, &conn_str).await;
                let end_offset_ms = ctx.offset_ms();
                let error = result.as_ref().err().map(|e| e.to_string());

                if let Some(ref e) = error {
                    log::debug!("[GreenNewConn] Connect to {host} at +{offset_ms}ms failed: {e}");
                }

                ctx.results
                    .green_connect_attempts
                    .lock()
                    .push(GreenConnectAttempt {
                        offset_ms,
                        end_offset_ms,
                        host: host.clone(),
                        error,
                    });

                // Only the connect outcome matters, so release it immediately.
                drop(result);
                sleep(Duration::from_millis(2000)).await;
            }
        });
    }

    while let Some(joined) = monitors.join_next().await {
        joined?;
    }

    log::info!("[GreenNewConn] Task completed");
    Ok(())
}

/// Direct blue connectivity: opens a non-wrapper connection and runs SELECT 1 in a loop
/// until it fails (connection dropped during switchover).
///
/// This is the baseline the whole suite rests on: it is what proves the switchover
/// disrupted an ordinary client, so it runs for every engine. Surviving an event that
/// never reached the client would prove nothing about the wrapper.
async fn direct_blue_connectivity_task(
    engine: DatabaseEngine,
    target: Target,
    ctx: TaskContext,
) -> TaskResult {
    let mut client = ctx
        .setup(raw_connect(engine, &target.host, target.port, &target))
        .await
        .map_err(|e| format!("[DirectBlueConn] Initial connect failed: {e}"))?;

    log::info!("[DirectBlueConn] Connection established, starting monitoring");

    while !ctx.is_cancelled() {
        if let Err(e) = raw_execute(&mut client, "SELECT 1").await {
            let offset_ms = ctx.offset_ms() as u64;
            ctx.results
                .direct_blue_lost_connection_ms
                .store(offset_ms, Ordering::Release);
            log::info!("[DirectBlueConn] Connection lost at +{offset_ms}ms: {e}");
            break;
        }
        sleep(Duration::from_secs(1)).await;
    }

    log::info!("[DirectBlueConn] Task completed");
    Ok(())
}

/// Direct blue idle: opens a connection, issues nothing on it, and polls `is_closed()`
/// until it reports closed (detects a server-side disconnect during switchover).
///
/// PG only, because `sqlx::MySqlConnection` exposes no passive closed-check — the nearest
/// equivalent is `ping()`, which puts traffic on the connection and so stops it being
/// idle. The engine-agnostic disruption baseline is the task above; this one only adds a
/// reported timing, so its absence for MySQL costs no assertion.
async fn direct_blue_idle_task(
    engine: DatabaseEngine,
    target: Target,
    ctx: TaskContext,
) -> TaskResult {
    if engine != DatabaseEngine::Pg {
        ctx.sync().await;
        log::info!("[DirectBlueIdle] Skipped (no passive closed-check for {engine:?})");
        return Ok(());
    }

    let conn_str = tokio_conn_str(&target);
    let conn_closed = Arc::new(AtomicBool::new(false));

    let client = ctx
        .setup(async {
            let (client, connection) = tokio_postgres::connect(&conn_str, make_tls_connector())
                .await
                .map_err(|e| format!("[DirectBlueIdle] Initial connect failed: {e}"))?;

            // Spawn the connection future; capture its completion as a signal.
            let conn_closed = Arc::clone(&conn_closed);
            tokio::spawn(async move {
                let _ = connection.await;
                conn_closed.store(true, Ordering::Release);
            });

            Ok::<_, String>(client)
        })
        .await?;

    log::info!("[DirectBlueIdle] Connection established, starting monitoring");

    while !ctx.is_cancelled() {
        if client.is_closed() || conn_closed.load(Ordering::Acquire) {
            let offset_ms = ctx.offset_ms() as u64;
            ctx.results
                .direct_blue_idle_lost_connection_ms
                .store(offset_ms, Ordering::Release);
            log::info!("[DirectBlueIdle] Connection closed at +{offset_ms}ms");
            break;
        }
        sleep(Duration::from_secs(1)).await;
    }

    log::info!("[DirectBlueIdle] Task completed");
    Ok(())
}

/// DNS monitor: resolves the blue endpoint's IP in a loop, records when it changes.
async fn dns_monitor_task(instances: Vec<DeploymentEndpoint>, ctx: TaskContext) -> TaskResult {
    if instances.is_empty() {
        ctx.sync().await;
        log::info!("[DnsMonitor] Skipped (no blue instance endpoints discovered)");
        return Ok(());
    }

    // Resolve the initial IP.
    let mut initial_ips = Vec::with_capacity(instances.len());
    for instance in &instances {
        let initial_ip = resolve_ip(&instance.host, instance.port).await;
        log::info!(
            "[DnsMonitor] Initial IP for {}: {initial_ip:?}",
            instance.host
        );
        initial_ips.push(initial_ip);
    }

    ctx.sync().await;
    log::info!(
        "[DnsMonitor] Starting monitoring of {} instance endpoint(s)",
        instances.len()
    );

    let mut monitors = JoinSet::new();
    for (instance, initial_ip) in instances.into_iter().zip(initial_ips) {
        let ctx = ctx.clone();
        monitors.spawn(async move {
            while !ctx.is_cancelled() {
                let current_ip = resolve_ip(&instance.host, instance.port).await;
                if current_ip != initial_ip && current_ip.is_some() {
                    let offset_ms = ctx.offset_ms() as u64;
                    ctx.results
                        .dns_instance_changed_ms
                        .lock()
                        .push((instance.host.clone(), Some(offset_ms)));
                    log::info!(
                        "[DnsMonitor] DNS changed for {} at +{offset_ms}ms: {:?} -> {:?}",
                        instance.host,
                        initial_ip,
                        current_ip
                    );
                    return;
                }
                sleep(Duration::from_secs(2)).await;
            }
            ctx.results
                .dns_instance_changed_ms
                .lock()
                .push((instance.host.clone(), None));
        });
    }

    while let Some(joined) = monitors.join_next().await {
        joined?;
    }

    log::info!("[DnsMonitor] Task completed");
    Ok(())
}

/// Watches the wrapper's own published phase for a regression, which is how a rollback
/// shows up while it is happening rather than only afterwards. A phase returning to
/// CREATED after reaching PREPARATION or later is a rollback; returning to CREATED after
/// COMPLETED is the normal post-switchover reset.
async fn rollback_detection_task(app: Arc<BgApp>, bgd_id: String, ctx: TaskContext) -> TaskResult {
    ctx.sync().await;
    log::info!("[RollbackDetection] Starting rollback monitoring for id: {bgd_id}");

    let core_services = app.core_services();
    let mut highest_phase = BlueGreenPhase::NotCreated;

    while !ctx.is_cancelled() {
        if let Some(provider) = core_services
            .storage_service
            .get_blue_green_provider(&bgd_id)
            && let Some(status) = provider.summary_status()
        {
            let phase = status.phase;

            if phase == BlueGreenPhase::Created
                && highest_phase >= BlueGreenPhase::Preparation
                && highest_phase != BlueGreenPhase::Completed
            {
                let detail = format!("phase regressed from {highest_phase:?} to Created");
                log::warn!("[RollbackDetection] Rollback detected: {detail}");
                *ctx.results.rollback_details.lock() = Some(detail);
                break;
            }

            if phase > highest_phase {
                highest_phase = phase;
                *ctx.results.wrapper_highest_phase.lock() = Some(highest_phase);
                log::debug!("[RollbackDetection] Phase advanced to {highest_phase:?}");
            }
        }

        sleep(Duration::from_millis(100)).await;
    }

    log::info!("[RollbackDetection] Task completed");
    Ok(())
}

async fn green_topology_monitor_task(
    engine: DatabaseEngine,
    green_endpoints: Vec<DeploymentEndpoint>,
    target: Target,
    deployment: DatabaseEngineDeployment,
    ctx: TaskContext,
) -> TaskResult {
    if green_endpoints.is_empty() {
        ctx.sync().await;
        log::info!("[GreenTopologyMonitor] Skipped (no green endpoints discovered)");
        return Ok(());
    }

    let Some(status_query) = bg_status_query(engine, deployment) else {
        ctx.sync().await;
        log::info!("[GreenTopologyMonitor] Skipped (no status query for this deployment)");
        return Ok(());
    };

    let mut clients = Vec::new();
    for endpoint in &green_endpoints {
        match raw_connect(engine, &endpoint.host, endpoint.port, &target).await {
            Ok(client) => {
                log::info!("[GreenTopologyMonitor] Connected to {}", endpoint.host);
                clients.push((endpoint.clone(), client));
            }
            Err(e) => log::warn!(
                "[GreenTopologyMonitor] Connect to {} failed: {e}",
                endpoint.host
            ),
        }
    }

    ctx.sync().await;
    log::info!(
        "[GreenTopologyMonitor] Starting monitoring of {} green node(s)",
        clients.len()
    );

    let mut monitors = JoinSet::new();
    for (endpoint, client) in clients {
        let ctx = ctx.clone();
        let status_query = status_query.to_string();
        let target = target.clone();
        monitors.spawn(async move {
            let mut active_client = Some(client);
            while !ctx.is_cancelled() {
                // The green node is dropped and renamed during switchover, which is
                // exactly when its most interesting transitions occur. Reopen and keep
                // polling rather than abandoning the node on the first error.
                if active_client.is_none() {
                    match raw_connect(engine, &endpoint.host, endpoint.port, &target).await {
                        Ok(client) => {
                            active_client = Some(client);
                            log::debug!(
                                "[GreenTopologyMonitor @ {}] Reconnected",
                                endpoint.host
                            );
                        }
                        Err(e) => {
                            log::debug!(
                                "[GreenTopologyMonitor @ {}] Reconnect failed: {e}",
                                endpoint.host
                            );
                            sleep(Duration::from_secs(1)).await;
                            continue;
                        }
                    }
                }

                let Some(ref mut client) = active_client else {
                    continue;
                };

                match raw_status_rows(client, &status_query).await {
                    Ok(rows) => {
                        for (role, status) in rows {
                            let offset_ms = ctx.offset_ms();
                            if ctx
                                .results
                                .record_status(&endpoint.host, role, &status, offset_ms)
                            {
                                log::info!(
                                    "[GreenTopologyMonitor @ {}] {role:?} reached {status} at +{offset_ms}ms",
                                    endpoint.host
                                );
                            }
                        }
                    }
                    Err(e) => {
                        log::debug!(
                            "[GreenTopologyMonitor @ {}] Query failed: {e}",
                            endpoint.host
                        );
                        active_client = None;
                    }
                }
                sleep(Duration::from_secs(1)).await;
            }
        });
    }

    while let Some(joined) = monitors.join_next().await {
        joined?;
    }

    log::info!("[GreenTopologyMonitor] Task completed");
    Ok(())
}

async fn green_wrapper_connectivity_task(
    driver: TestDriver,
    app: Arc<BgApp>,
    green_endpoints: Vec<DeploymentEndpoint>,
    target: Target,
    ctx: TaskContext,
) -> TaskResult {
    if green_endpoints.is_empty() {
        ctx.sync().await;
        log::info!("[WrapperGreenConnectivity] Skipped (no green endpoints discovered)");
        return Ok(());
    }

    let mut connections = Vec::new();
    for endpoint in &green_endpoints {
        let mut green_target = target.clone();
        green_target.host = endpoint.host.clone();
        green_target.port = endpoint.port;
        let conn_str = bg_url(driver, &green_target);

        match bg_connect(&app, &conn_str).await {
            Ok(client) => {
                log::info!("[WrapperGreenConnectivity] Connected to {}", endpoint.host);
                connections.push((endpoint.clone(), client));
            }
            Err(e) => log::warn!(
                "[WrapperGreenConnectivity] Initial connect to {} failed: {e}",
                endpoint.host
            ),
        }
    }

    ctx.sync().await;
    log::info!(
        "[WrapperGreenConnectivity] Starting monitoring of {} green connection(s)",
        connections.len()
    );

    let mut monitors = JoinSet::new();
    for (endpoint, mut client) in connections {
        let ctx = ctx.clone();
        monitors.spawn(async move {
            while !ctx.is_cancelled() {
                let start = Instant::now();
                let result = bg_query(&mut client, "SELECT 1").await;
                let end = Instant::now();

                ctx.results
                    .green_wrapper_execute_times
                    .lock()
                    .push(TimeHolder {
                        start_time: start,
                        end_time: end,
                        error: result.as_ref().err().map(|e| e.to_string()),
                    });

                if let Err(e) = result {
                    let offset_ms = end.duration_since(ctx.test_start).as_millis() as u64;
                    ctx.results
                        .green_wrapper_lost_connection_ms
                        .lock()
                        .push((endpoint.host.clone(), Some(offset_ms)));
                    log::info!(
                        "[WrapperGreenConnectivity] Connection to {} lost at +{offset_ms}ms: {e}",
                        endpoint.host
                    );
                    return;
                }

                sleep(Duration::from_secs(1)).await;
            }
            ctx.results
                .green_wrapper_lost_connection_ms
                .lock()
                .push((endpoint.host.clone(), None));
        });
    }

    while let Some(joined) = monitors.join_next().await {
        joined?;
    }

    log::info!("[WrapperGreenConnectivity] Task completed");
    Ok(())
}

async fn green_dns_monitor_task(
    green_endpoints: Vec<DeploymentEndpoint>,
    ctx: TaskContext,
) -> TaskResult {
    if green_endpoints.is_empty() {
        ctx.sync().await;
        log::info!("[GreenDnsMonitor] Skipped (no green endpoints discovered)");
        return Ok(());
    }

    for endpoint in &green_endpoints {
        let initial_ip = resolve_ip(&endpoint.host, endpoint.port).await;
        log::info!(
            "[GreenDnsMonitor] Initial IP for {}: {initial_ip:?}",
            endpoint.host
        );
    }

    ctx.sync().await;
    log::info!(
        "[GreenDnsMonitor] Starting monitoring of {} green endpoint(s)",
        green_endpoints.len()
    );

    let mut monitors = JoinSet::new();
    for endpoint in green_endpoints {
        let ctx = ctx.clone();
        monitors.spawn(async move {
            while !ctx.is_cancelled() {
                sleep(Duration::from_secs(1)).await;
                if resolve_ip(&endpoint.host, endpoint.port).await.is_none() {
                    let offset_ms = ctx.offset_ms() as u64;
                    ctx.results
                        .dns_green_removed_ms
                        .lock()
                        .push((endpoint.host.clone(), Some(offset_ms)));
                    log::info!(
                        "[GreenDnsMonitor] DNS removed for {} at +{offset_ms}ms",
                        endpoint.host
                    );
                    return;
                }
            }
            ctx.results
                .dns_green_removed_ms
                .lock()
                .push((endpoint.host.clone(), None));
        });
    }

    while let Some(joined) = monitors.join_next().await {
        joined?;
    }

    log::info!("[GreenDnsMonitor] Task completed");
    Ok(())
}

/// Topology/status monitor: queries the B/G status table directly to track phase
/// transitions (AVAILABLE -> SWITCHOVER_INITIATED -> SWITCHOVER_IN_PROGRESS -> ...).
///
/// Each row is tagged with the side it describes, since the query returns rows for both
/// sides regardless of which node answered it.
async fn topology_monitor_task(
    engine: DatabaseEngine,
    target: Target,
    deployment: DatabaseEngineDeployment,
    ctx: TaskContext,
) -> TaskResult {
    let Some(status_query) = bg_status_query(engine, deployment) else {
        log::info!(
            "[TopologyMonitor] No status query for {:?}/{:?}, skipping",
            engine,
            deployment
        );
        ctx.sync().await;
        return Ok(());
    };

    let client = ctx
        .setup(raw_connect(engine, &target.host, target.port, &target))
        .await
        .map_err(|e| format!("[TopologyMonitor] Initial connect failed: {e}"))?;

    log::info!("[TopologyMonitor] Connection established, query: {status_query}");
    log::info!("[TopologyMonitor] Starting monitoring");

    let mut active_client = Some(client);

    while !ctx.is_cancelled() {
        // The blue connection is dropped during switchover, which is exactly when the
        // most interesting transitions occur. Reopen it and keep polling so the status
        // sequence is captured all the way through.
        if active_client.is_none() {
            match raw_connect(engine, &target.host, target.port, &target).await {
                Ok(client) => {
                    active_client = Some(client);
                    log::debug!("[TopologyMonitor] Reconnected");
                }
                Err(e) => {
                    log::debug!("[TopologyMonitor] Reconnect failed: {e}");
                    sleep(Duration::from_secs(1)).await;
                    continue;
                }
            }
        }

        let Some(ref mut client) = active_client else {
            continue;
        };

        match raw_status_rows(client, status_query).await {
            Ok(rows) => {
                for (role, status) in rows {
                    let offset_ms = ctx.offset_ms();
                    if !ctx
                        .results
                        .record_status(&target.host, role, &status, offset_ms)
                    {
                        continue;
                    }
                    log::info!("[TopologyMonitor] {role:?} reached {status} at +{offset_ms}ms");

                    // Only the green side completing means the switchover is done; the
                    // blue side reports its own terminal states on the way there.
                    if role == StatusRole::Green && status.to_uppercase().contains("COMPLETED") {
                        ctx.results.mark_switchover_completed(offset_ms);
                    }
                }
            }
            Err(e) => {
                log::debug!("[TopologyMonitor] Query failed: {e}");
                // Connection may have dropped during switchover — this is expected.
                active_client = None;
            }
        }
        sleep(Duration::from_secs(1)).await;
    }

    log::info!("[TopologyMonitor] Task completed");
    Ok(())
}

/// Switchover trigger: waits for all tasks to be ready, then waits 30s for
/// baseline measurements, triggers the switchover via RDS API, and polls
/// the deployment status until SWITCHOVER_COMPLETED or timeout.
async fn switchover_trigger_task(
    rds_client: RdsClient,
    bg_id: String,
    ctx: TaskContext,
) -> TaskResult {
    ctx.sync().await;
    log::info!("[SwitchoverTrigger] All tasks ready. Waiting 30s for baseline...");

    sleep(Duration::from_secs(30)).await;

    log::info!("[SwitchoverTrigger] Triggering switchover for B/G deployment: {bg_id}");
    let trigger_offset_ms = ctx.offset_ms() as u64;
    ctx.results
        .bg_trigger_time
        .store(trigger_offset_ms, Ordering::Release);

    rds_client
        .switchover_blue_green_deployment()
        .blue_green_deployment_identifier(&bg_id)
        .send()
        .await
        .map_err(|e| format!("[SwitchoverTrigger] Switchover API call failed: {e}"))?;

    log::info!("[SwitchoverTrigger] Switchover triggered at +{trigger_offset_ms}ms");

    // Poll the B/G deployment status until SWITCHOVER_COMPLETED or timeout.
    let poll_deadline = Instant::now() + Duration::from_secs(300);
    loop {
        if Instant::now() >= poll_deadline {
            log::warn!("[SwitchoverTrigger] Polling deadline reached without SWITCHOVER_COMPLETED");
            break;
        }

        match rds_client
            .describe_blue_green_deployments()
            .blue_green_deployment_identifier(&bg_id)
            .send()
            .await
        {
            Ok(output) => {
                let deployments = output.blue_green_deployments();
                if let Some(deployment) = deployments.first() {
                    let status = deployment.status().unwrap_or("UNKNOWN");
                    log::debug!("[SwitchoverTrigger] Current status: {status}");
                    // Only SWITCHOVER_COMPLETED means the switchover is done. AVAILABLE is
                    // the deployment's *pre*-switchover steady state, so accepting it here
                    // would mark completion on the first poll and make every
                    // post-switchover assertion measure from the middle of the switchover.
                    if status == "SWITCHOVER_COMPLETED" {
                        let offset_ms = ctx.offset_ms();
                        log::info!(
                            "[SwitchoverTrigger] Deployment reached {status} at +{offset_ms}ms"
                        );
                        ctx.results.mark_switchover_completed(offset_ms);
                        break;
                    }
                }
            }
            Err(e) => {
                log::debug!("[SwitchoverTrigger] DescribeBlueGreenDeployments error: {e}");
            }
        }

        sleep(Duration::from_secs(5)).await;
    }

    log::info!("[SwitchoverTrigger] Task completed");
    Ok(())
}

// ═══════════════════════════════════════════════════════════════════════════════
// Helpers
// ═══════════════════════════════════════════════════════════════════════════════

/// Build a TLS connector that trusts the RDS CA bundle the host bind-mounts into the
/// container, the same trust anchor the harness's rustls path uses.
fn make_tls_connector() -> postgres_native_tls::MakeTlsConnector {
    let pem = std::fs::read(RDS_CA_BUNDLE).expect("read RDS CA bundle");
    let mut builder = native_tls::TlsConnector::builder();
    let mut reader = std::io::BufReader::new(pem.as_slice());
    for cert in rustls_pemfile::certs(&mut reader) {
        let der = cert.expect("parse RDS CA bundle");
        builder.add_root_certificate(
            native_tls::Certificate::from_der(&der).expect("load RDS CA certificate"),
        );
    }
    postgres_native_tls::MakeTlsConnector::new(builder.build().expect("build native-tls connector"))
}

// ═══════════════════════════════════════════════════════════════════════════════
// Driver abstraction
// ═══════════════════════════════════════════════════════════════════════════════

/// Shared wrapper services for the run.
///
/// `App` owns the `CoreServicesContainer`, which holds the storage the blue/green
/// status provider is keyed in. One `App` must be shared across every connection:
/// constructing one per connection gives each its own provider and monitor pair.
enum BgApp {
    TokioPostgres(
        App<
            aws_advanced_rust_wrapper_tokio_postgres::TokioDriverDialect<
                postgres_native_tls::MakeTlsConnector,
            >,
        >,
    ),
    SqlxPostgres(App<aws_advanced_rust_wrapper_sqlx_postgres::SqlxPgDriverDialect>),
    SqlxMysql(App<aws_advanced_rust_wrapper_sqlx_mysql::SqlxMySqlDriverDialect>),
}

impl BgApp {
    fn new(driver: TestDriver) -> Self {
        match driver {
            TestDriver::TokioPostgres => BgApp::TokioPostgres(App::new()),
            TestDriver::SqlxPostgres => BgApp::SqlxPostgres(App::new()),
            TestDriver::SqlxMysql => BgApp::SqlxMysql(App::new()),
        }
    }

    fn core_services(&self) -> Arc<CoreServicesContainer> {
        match self {
            BgApp::TokioPostgres(app) => app.core_services(),
            BgApp::SqlxPostgres(app) => app.core_services(),
            BgApp::SqlxMysql(app) => app.core_services(),
        }
    }
}

/// Opaque client wrapper — holds the connected client for any supported driver.
enum BgClient {
    TokioPostgres(
        aws_advanced_rust_wrapper_tokio_postgres::AwsClient<postgres_native_tls::MakeTlsConnector>,
    ),
    SqlxPostgres(AwsPgConnection),
    SqlxMysql(AwsMySqlConnection),
}

/// Connect using the shared `App` and the given connection string.
async fn bg_connect(
    app: &BgApp,
    conn_str: &str,
) -> Result<BgClient, Box<dyn std::error::Error + Send + Sync>> {
    match app {
        BgApp::TokioPostgres(app) => {
            let tls = make_tls_connector();
            let client =
                aws_advanced_rust_wrapper_tokio_postgres::connect(app, conn_str, tls).await?;
            Ok(BgClient::TokioPostgres(client))
        }
        BgApp::SqlxPostgres(app) => {
            let conn = AwsPgConnection::connect(app, conn_str).await?;
            Ok(BgClient::SqlxPostgres(conn))
        }
        BgApp::SqlxMysql(app) => {
            let conn = AwsMySqlConnection::connect(app, conn_str).await?;
            Ok(BgClient::SqlxMysql(conn))
        }
    }
}

/// Execute a query on the client. Returns Ok(()) on success, Err on failure.
async fn bg_query(
    client: &mut BgClient,
    sql: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    match client {
        BgClient::TokioPostgres(c) => {
            c.query(sql, &[]).await?;
            Ok(())
        }
        BgClient::SqlxPostgres(c) => {
            sqlx::query(sqlx::AssertSqlSafe(sql)).execute(c).await?;
            Ok(())
        }
        BgClient::SqlxMysql(c) => {
            sqlx::query(sqlx::AssertSqlSafe(sql)).execute(c).await?;
            Ok(())
        }
    }
}

/// Returns the appropriate sleep query for the driver's engine.
///
/// Five seconds so that a query is nearly always in flight when the switchover hold
/// begins, which is the state the pre-switchover execute timings exist to capture.
fn bg_sleep_query(driver: TestDriver) -> &'static str {
    match driver {
        TestDriver::TokioPostgres | TestDriver::SqlxPostgres => "SELECT pg_catalog.pg_sleep(5)",
        TestDriver::SqlxMysql => "SELECT SLEEP(5)",
    }
}

/// Identifies the server a connection actually landed on.
fn bg_hostname_query(driver: TestDriver) -> &'static str {
    match driver {
        TestDriver::TokioPostgres | TestDriver::SqlxPostgres => {
            "SELECT pg_catalog.inet_server_addr()::text"
        }
        TestDriver::SqlxMysql => "SELECT @@hostname",
    }
}

/// Execute a query returning a single text-ish column.
async fn bg_query_scalar(
    client: &mut BgClient,
    sql: &str,
) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
    match client {
        BgClient::TokioPostgres(c) => {
            let rows = c.query(sql, &[]).await?;
            Ok(rows
                .first()
                .and_then(|row| row.try_get::<_, Option<String>>(0).ok().flatten()))
        }
        BgClient::SqlxPostgres(c) => {
            use sqlx::Row;
            let row = sqlx::query(sqlx::AssertSqlSafe(sql)).fetch_one(c).await?;
            Ok(row.try_get::<Option<String>, _>(0).ok().flatten())
        }
        BgClient::SqlxMysql(c) => {
            use sqlx::Row;
            let row = sqlx::query(sqlx::AssertSqlSafe(sql)).fetch_one(c).await?;
            Ok(row.try_get::<Option<String>, _>(0).ok().flatten())
        }
    }
}

async fn resolve_ip(host: &str, port: u16) -> Option<IpAddr> {
    let addr_str = format!("{host}:{port}");
    match lookup_host(&addr_str).await {
        Ok(mut addrs) => addrs.next().map(|a| a.ip()),
        Err(_) => None,
    }
}

/// Extract the "status" value from a SimpleQueryRow.
/// The B/G status query returns columns: id, hostId, endpoint, port, role, status, version.
/// We find the column named "status" by checking column metadata.
fn get_column<'a>(
    row: &'a tokio_postgres::SimpleQueryRow,
    name: &str,
    fallback_index: usize,
) -> Option<&'a str> {
    if let Some(index) = row
        .columns()
        .iter()
        .position(|col| col.name().eq_ignore_ascii_case(name))
    {
        return row.try_get(index).ok().flatten();
    }
    // Fall back to the column's position in the explicit Aurora PG projection
    // (id, hostId, endpoint, port, role, status, version). `try_get` rather than `get`
    // because the Multi-AZ Instance query is a `SELECT *` whose shape is not ours to
    // control, and `get` panics on a narrower row.
    row.try_get(fallback_index).ok().flatten()
}

/// A direct, non-wrapper connection used only for reading deployment status. Routing
/// status polling through the wrapper would distort it, since the plugin suspends and
/// substitutes during switchover.
enum RawClient {
    Pg(tokio_postgres::Client),
    MySql(sqlx::MySqlConnection),
}

async fn raw_connect(
    engine: DatabaseEngine,
    host: &str,
    port: u16,
    target: &Target,
) -> Result<RawClient, Box<dyn std::error::Error + Send + Sync>> {
    match engine {
        DatabaseEngine::Pg => {
            let mut endpoint_target = target.clone();
            endpoint_target.host = host.to_string();
            endpoint_target.port = port;
            let conn_str = tokio_conn_str(&endpoint_target);
            let (client, connection) =
                tokio_postgres::connect(&conn_str, make_tls_connector()).await?;
            tokio::spawn(async move {
                let _ = connection.await;
            });
            Ok(RawClient::Pg(client))
        }
        DatabaseEngine::Mysql => {
            use sqlx::Connection;
            let url = format!(
                "mysql://{}:{}@{}:{}/{}",
                target.user, target.password, host, port, target.dbname
            );
            Ok(RawClient::MySql(
                sqlx::MySqlConnection::connect(&url).await?,
            ))
        }
    }
}

/// Run a statement on a raw connection and discard the rows. Used for the plain
/// connectivity probe, where only success or failure matters.
async fn raw_execute(
    client: &mut RawClient,
    sql: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    match client {
        RawClient::Pg(c) => {
            c.simple_query(sql).await?;
        }
        RawClient::MySql(c) => {
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&mut *c)
                .await?;
        }
    }
    Ok(())
}

/// Returns the side and status of every row, in row order.
async fn raw_status_rows(
    client: &mut RawClient,
    sql: &str,
) -> Result<Vec<(StatusRole, String)>, Box<dyn std::error::Error + Send + Sync>> {
    match client {
        RawClient::Pg(c) => {
            let messages = c.simple_query(sql).await?;
            Ok(messages
                .iter()
                .filter_map(|msg| {
                    let tokio_postgres::SimpleQueryMessage::Row(row) = msg else {
                        return None;
                    };
                    let status = get_column(row, "status", 5)?;
                    let role = StatusRole::parse(
                        get_column(row, "role", 4),
                        get_column(row, "version", 6),
                    );
                    Some((role, status.to_string()))
                })
                .collect())
        }
        RawClient::MySql(c) => {
            use sqlx::Row;
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_all(&mut *c)
                .await?;
            Ok(rows
                .iter()
                .filter_map(|row| {
                    let status: String =
                        row.try_get::<Option<String>, _>("status").ok().flatten()?;
                    let role = row.try_get::<Option<String>, _>("role").ok().flatten();
                    let version = row.try_get::<Option<String>, _>("version").ok().flatten();
                    Some((
                        StatusRole::parse(role.as_deref(), version.as_deref()),
                        status,
                    ))
                })
                .collect())
        }
    }
}

/// Returns the B/G status query for the given engine and deployment.
fn bg_status_query(
    engine: DatabaseEngine,
    deployment: DatabaseEngineDeployment,
) -> Option<&'static str> {
    match (engine, deployment) {
        (DatabaseEngine::Pg, DatabaseEngineDeployment::Aurora) => Some(
            "SELECT id, SPLIT_PART(endpoint, '.', 1) as hostId, endpoint, port, role, status, version \
             FROM pg_catalog.get_blue_green_fast_switchover_metadata('aws_rust_driver')",
        ),
        (DatabaseEngine::Pg, DatabaseEngineDeployment::RdsMultiAzInstance) => {
            Some("SELECT * FROM rds_tools.show_topology('aws_rust_driver')")
        }
        (DatabaseEngine::Mysql, DatabaseEngineDeployment::Aurora) => Some(
            "SELECT id, SUBSTRING_INDEX(endpoint, '.', 1) as hostId, endpoint, port, role, status, version \
             FROM mysql.rds_topology",
        ),
        (DatabaseEngine::Mysql, DatabaseEngineDeployment::RdsMultiAzInstance) => Some(
            "SELECT id, SUBSTRING_INDEX(endpoint, '.', 1) as hostId, endpoint, port, role, status, version \
             FROM mysql.rds_topology",
        ),
        _ => None,
    }
}

async fn discover_endpoints(
    rds_client: &RdsClient,
    bg_id: &str,
    deployment: DatabaseEngineDeployment,
    default_port: u16,
    side: DeploymentSide,
) -> Vec<DeploymentEndpoint> {
    let tag = match side {
        DeploymentSide::Blue => "BlueDiscovery",
        DeploymentSide::Green => "GreenDiscovery",
    };

    let output = rds_client
        .describe_blue_green_deployments()
        .blue_green_deployment_identifier(bg_id)
        .send()
        .await
        .unwrap_or_else(|e| panic!("[{tag}] describe_blue_green_deployments failed: {e}"));

    let deployment_info = output
        .blue_green_deployments()
        .first()
        .cloned()
        .unwrap_or_else(|| panic!("[{tag}] B/G deployment not found: {bg_id}"));

    let arn = match side {
        DeploymentSide::Blue => deployment_info.source(),
        DeploymentSide::Green => deployment_info.target(),
    }
    .unwrap_or_else(|| panic!("[{tag}] No ARN for this side of B/G deployment {bg_id}"))
    .to_string();

    let hosts = match deployment {
        DatabaseEngineDeployment::RdsMultiAzInstance => {
            vec![(describe_instance_address(rds_client, &arn).await, true)]
        }
        DatabaseEngineDeployment::Aurora => {
            let clusters = rds_client
                .describe_db_clusters()
                .db_cluster_identifier(&arn)
                .send()
                .await
                .unwrap_or_else(|e| panic!("[{tag}] describe_db_clusters failed: {e}"));

            let cluster = clusters
                .db_clusters()
                .first()
                .unwrap_or_else(|| panic!("[{tag}] Cluster not found: {arn}"));

            let members: Vec<(String, bool)> = cluster
                .db_cluster_members()
                .iter()
                .filter_map(|m| {
                    m.db_instance_identifier()
                        .map(|id| (id.to_string(), m.is_cluster_writer().unwrap_or(false)))
                })
                .collect();

            if members.is_empty() {
                panic!("[{tag}] Cluster has no members: {arn}");
            }

            let mut hosts = Vec::with_capacity(members.len());
            for (member_id, is_writer) in &members {
                hosts.push((
                    describe_instance_address(rds_client, member_id).await,
                    *is_writer,
                ));
            }
            hosts
        }
        other => panic!("[{tag}] Unsupported deployment for endpoint discovery: {other:?}"),
    };

    let mut endpoints: Vec<DeploymentEndpoint> = hosts
        .into_iter()
        .map(|(host, is_writer)| DeploymentEndpoint {
            host,
            port: default_port,
            is_writer,
        })
        .collect();

    endpoints.sort_by(|a, b| a.host.cmp(&b.host));
    endpoints.dedup_by(|a, b| a.host == b.host);
    endpoints
}

async fn describe_instance_address(rds_client: &RdsClient, instance_id: &str) -> String {
    let output = rds_client
        .describe_db_instances()
        .db_instance_identifier(instance_id)
        .send()
        .await
        .unwrap_or_else(|e| {
            panic!("[EndpointDiscovery] describe_db_instances failed for {instance_id}: {e}")
        });

    let instance = output
        .db_instances()
        .first()
        .unwrap_or_else(|| panic!("[EndpointDiscovery] Instance not found: {instance_id}"));

    instance
        .endpoint()
        .and_then(|endpoint| endpoint.address())
        .unwrap_or_else(|| {
            panic!("[EndpointDiscovery] Instance has no endpoint address: {instance_id}")
        })
        .to_lowercase()
}

// ═══════════════════════════════════════════════════════════════════════════════
// Metrics printing
// ═══════════════════════════════════════════════════════════════════════════════

fn print_metrics(results: &BlueGreenResults, test_start: Instant) {
    let trigger_ms = results.bg_trigger_time.load(Ordering::Acquire);

    log::info!("╔══════════════════════════════════════════════════════════════╗");
    log::info!("║          BLUE/GREEN SWITCHOVER METRICS                      ║");
    log::info!("╠══════════════════════════════════════════════════════════════╣");
    log::info!("║ B/G Trigger Time:              +{trigger_ms}ms from test start");

    let direct_lost = results
        .direct_blue_lost_connection_ms
        .load(Ordering::Acquire);
    if direct_lost > 0 {
        let offset = direct_lost as i64 - trigger_ms as i64;
        log::info!("║ Direct Blue Lost (SELECT 1):   +{offset}ms from trigger");
    } else {
        log::info!("║ Direct Blue Lost (SELECT 1):   not detected");
    }

    let idle_lost = results
        .direct_blue_idle_lost_connection_ms
        .load(Ordering::Acquire);
    if idle_lost > 0 {
        let offset = idle_lost as i64 - trigger_ms as i64;
        log::info!("║ Direct Blue Idle Lost:         +{offset}ms from trigger");
    } else {
        log::info!("║ Direct Blue Idle Lost:         not detected");
    }

    let dns_changes = results.dns_instance_changed_ms.lock();
    if dns_changes.is_empty() {
        log::info!("║ Blue DNS Changed:              no instance endpoints monitored");
    } else {
        log::info!("║ Blue DNS Changed (per instance endpoint):");
        for (host, changed_ms) in dns_changes.iter() {
            match changed_ms {
                Some(changed_ms) => {
                    let offset = *changed_ms as i64 - trigger_ms as i64;
                    log::info!("║   {host:30} +{offset}ms from trigger");
                }
                None => log::info!("║   {host:30} not detected"),
            }
        }
    }
    drop(dns_changes);

    let green_dns = results.dns_green_removed_ms.lock();
    if green_dns.is_empty() {
        log::info!("║ Green DNS Removed:             no green endpoints monitored");
    } else {
        log::info!("║ Green DNS Removed (per green endpoint):");
        for (host, removed_ms) in green_dns.iter() {
            match removed_ms {
                Some(removed_ms) => {
                    let offset = *removed_ms as i64 - trigger_ms as i64;
                    log::info!("║   {host:30} +{offset}ms from trigger");
                }
                None => log::info!("║   {host:30} not detected"),
            }
        }
    }
    drop(green_dns);

    let green_lost = results.green_wrapper_lost_connection_ms.lock();
    for (host, lost_ms) in green_lost.iter() {
        match lost_ms {
            Some(lost_ms) => {
                let offset = *lost_ms as i64 - trigger_ms as i64;
                log::info!("║ Green Wrapper Lost: {host:30} +{offset}ms from trigger");
            }
            None => log::info!("║ Green Wrapper Lost: {host:30} not detected"),
        }
    }
    drop(green_lost);

    log::info!("╠══════════════════════════════════════════════════════════════╣");
    log::info!("║ Wrapper Execute Times (green):");
    let green_times = results.green_wrapper_execute_times.lock();
    if green_times.is_empty() {
        log::info!("║   No green executions recorded");
    } else {
        let successful: Vec<_> = green_times.iter().filter(|t| t.error.is_none()).collect();
        let failed: Vec<_> = green_times.iter().filter(|t| t.error.is_some()).collect();
        log::info!(
            "║   Successful: {} | Failed: {}",
            successful.len(),
            failed.len()
        );
        if !successful.is_empty() {
            let p99 = percentile_ms(&successful, 99.0);
            let max_ms = successful
                .iter()
                .map(|t| t.duration_ms())
                .max()
                .unwrap_or(0);
            log::info!("║   p99 execute time: {p99}ms");
            log::info!("║   max execute time: {max_ms}ms");
        }
    }
    drop(green_times);

    log::info!("╠══════════════════════════════════════════════════════════════╣");
    log::info!("║ Status Transitions (side, as reported by each node):");
    let observations = results.status_observations.lock();
    if observations.is_empty() {
        log::info!("║   none recorded");
    } else {
        let mut sorted: Vec<&StatusObservation> = observations.iter().collect();
        sorted.sort_by_key(|o| o.offset_ms);
        for o in sorted {
            let offset = o.offset_ms as i64 - trigger_ms as i64;
            log::info!(
                "║   {:<6} {:24} +{offset}ms from trigger  via {}",
                format!("{:?}", o.role),
                o.status,
                o.observed_on
            );
        }
    }
    drop(observations);

    log::info!("╠══════════════════════════════════════════════════════════════╣");
    log::info!("║ Wrapper Connect Times (new connections):");
    let connect_times = results.wrapper_connect_times.lock();
    if !connect_times.is_empty() {
        let successful: Vec<_> = connect_times.iter().filter(|t| t.error.is_none()).collect();
        let failed: Vec<_> = connect_times.iter().filter(|t| t.error.is_some()).collect();
        log::info!("║   Total attempts: {}", connect_times.len());
        log::info!("║   Successful: {}", successful.len());
        log::info!("║   Failed: {}", failed.len());
        if !successful.is_empty() {
            let p99 = percentile_ms(&successful, 99.0);
            let max_ms = successful
                .iter()
                .map(|t| t.duration_ms())
                .max()
                .unwrap_or(0);
            log::info!("║   p99 connect time: {p99}ms");
            log::info!("║   max connect time: {max_ms}ms");
        }
        // Show outliers (> 3x median or failed)
        if successful.len() > 2 {
            let median = percentile_ms(&successful, 50.0);
            let threshold = median * 3;
            let outliers: Vec<_> = connect_times
                .iter()
                .filter(|t| t.duration_ms() > threshold || t.error.is_some())
                .collect();
            if !outliers.is_empty() {
                log::info!("║   Outliers (>{threshold}ms or errors):");
                for t in outliers.iter().take(10) {
                    let offset = t.start_time.duration_since(test_start).as_millis() as i64
                        - trigger_ms as i64;
                    let err = t.error.as_deref().unwrap_or("");
                    log::info!(
                        "║     at +{offset}ms from trigger: {}ms {err}",
                        t.duration_ms()
                    );
                }
            }
        }
    }
    drop(connect_times);

    log::info!("╠══════════════════════════════════════════════════════════════╣");
    log::info!("║ Wrapper Execute Times (pre-switchover):");
    let pre_times = results.wrapper_pre_switchover_execute_times.lock();
    if !pre_times.is_empty() {
        let successful: Vec<_> = pre_times.iter().filter(|t| t.error.is_none()).collect();
        let failed: Vec<_> = pre_times.iter().filter(|t| t.error.is_some()).collect();
        log::info!(
            "║   Successful: {} | Failed: {}",
            successful.len(),
            failed.len()
        );
        if !successful.is_empty() {
            let p99 = percentile_ms(&successful, 99.0);
            log::info!("║   p99 execute time: {p99}ms");
        }
    }
    drop(pre_times);

    log::info!("╠══════════════════════════════════════════════════════════════╣");
    log::info!("║ Wrapper Execute Times (post-switchover):");
    let post_times = results.wrapper_post_switchover_execute_times.lock();
    if !post_times.is_empty() {
        let successful: Vec<_> = post_times.iter().filter(|t| t.error.is_none()).collect();
        let failed: Vec<_> = post_times.iter().filter(|t| t.error.is_some()).collect();
        log::info!(
            "║   Successful: {} | Failed: {}",
            successful.len(),
            failed.len()
        );
        if !failed.is_empty() {
            for t in failed.iter().take(5) {
                let offset =
                    t.start_time.duration_since(test_start).as_millis() as i64 - trigger_ms as i64;
                log::info!(
                    "║     FAIL at +{offset}ms: {}",
                    t.error.as_deref().unwrap_or("?")
                );
            }
        }
    }
    drop(post_times);

    log::info!("╠══════════════════════════════════════════════════════════════╣");
    log::info!("║ Host Verification (which server the wrapper reached):");
    let verifications = results.host_verifications.lock();
    if verifications.is_empty() {
        log::info!("║   no results");
    } else {
        let in_progress_ms = results.latest_status("IN_PROGRESS");

        let successful = verifications.iter().filter(|v| v.error.is_none()).count();
        let to_blue = verifications
            .iter()
            .filter(|v| v.error.is_none() && v.connected_to_blue)
            .count();
        let to_green = verifications
            .iter()
            .filter(|v| v.error.is_none() && !v.connected_to_blue)
            .count();
        log::info!("║   Total verification attempts: {}", verifications.len());
        log::info!("║   Successful: {successful}");
        log::info!("║   Dropped/failed: {}", verifications.len() - successful);
        log::info!("║   Connections to blue: {to_blue}");
        log::info!("║   Connections to green: {to_green}");

        match in_progress_ms {
            Some(in_progress_ms) => {
                let after_old_blue = verifications
                    .iter()
                    .filter(|v| v.offset_ms > in_progress_ms && v.connected_to_blue)
                    .count();
                log::info!("║   To old blue after IN_PROGRESS (ERROR if not 0): {after_old_blue}");
            }
            None => log::info!("║   To old blue after IN_PROGRESS: IN_PROGRESS not observed"),
        }

        let mut endpoints: Vec<&str> = verifications.iter().map(|v| v.endpoint.as_str()).collect();
        endpoints.sort_unstable();
        endpoints.dedup();
        log::info!("║   Per endpoint:");
        for endpoint in endpoints {
            let for_endpoint: Vec<_> = verifications
                .iter()
                .filter(|v| v.endpoint == endpoint)
                .collect();
            let ok = for_endpoint.iter().filter(|v| v.error.is_none()).count();
            let blue = for_endpoint
                .iter()
                .filter(|v| v.error.is_none() && v.connected_to_blue)
                .count();
            let after_old_blue = match in_progress_ms {
                Some(in_progress_ms) => for_endpoint
                    .iter()
                    .filter(|v| v.offset_ms > in_progress_ms && v.connected_to_blue)
                    .count(),
                None => 0,
            };
            log::info!(
                "║     {endpoint:50} attempts {} ok {ok} to blue {blue} to old blue after IN_PROGRESS {after_old_blue}",
                for_endpoint.len()
            );
        }
    }
    drop(verifications);

    log::info!("╚══════════════════════════════════════════════════════════════╝");
}

fn percentile_ms(times: &[&TimeHolder], pct: f64) -> u128 {
    if times.is_empty() {
        return 0;
    }
    let mut durations: Vec<u128> = times.iter().map(|t| t.duration_ms()).collect();
    durations.sort();
    let rank = if pct == 0.0 {
        0
    } else {
        ((pct / 100.0) * durations.len() as f64).ceil() as usize - 1
    };
    durations[rank.min(durations.len() - 1)]
}

// ═══════════════════════════════════════════════════════════════════════════════
// Assertions
// ═══════════════════════════════════════════════════════════════════════════════

/// Once the deployment reports SWITCHOVER_IN_PROGRESS, no wrapper connection may land on
/// the original blue server. Before switchover is initiated, every connection should.
fn assert_no_connections_to_old_blue(results: &BlueGreenResults) {
    let verifications = results.host_verifications.lock();
    if verifications.is_empty() {
        panic!("No host verification results recorded — cannot validate routing");
    }

    // An empty set means no status query is defined for this deployment, so there is no
    // anchor to measure against. A populated set that lacks the switchover transition is
    // a different matter: monitoring ran and should have observed it.
    if results.status_observations.lock().is_empty() {
        log::warn!(
            "No status transitions recorded (no status query for this deployment); \
             skipping old-blue routing assertion"
        );
        return;
    }

    // The latest IN_PROGRESS sighting across both sides: after it, every node agrees the
    // switchover is active, so reaching the old server cannot be excused by a lagging node.
    let Some(in_progress_ms) = results.latest_status("IN_PROGRESS") else {
        panic!(
            "Status transitions were recorded but SWITCHOVER_IN_PROGRESS was never observed, \
             so routing after switchover start cannot be validated. Recorded: {:?}",
            results
                .status_observations
                .lock()
                .iter()
                .map(|o| format!("{:?}/{}", o.role, o.status))
                .collect::<Vec<_>>()
        );
    };

    // The earliest INITIATED sighting: before it, no node had begun the transition.
    match results.earliest_status("INITIATED") {
        Some(initiated_ms) => {
            let before: Vec<_> = verifications
                .iter()
                .filter(|v| v.offset_ms < initiated_ms && v.error.is_none())
                .collect();
            let before_to_green = before.iter().filter(|v| !v.connected_to_blue).count();
            if before_to_green > 0 {
                for v in before.iter().filter(|v| !v.connected_to_blue).take(5) {
                    log::warn!(
                        "Before SWITCHOVER_INITIATED, +{}ms via {} reached {}",
                        v.offset_ms,
                        v.endpoint,
                        v.connected_host.as_deref().unwrap_or("?")
                    );
                }
            }

            log::info!(
                "Before SWITCHOVER_INITIATED ({initiated_ms}ms): {} connections, {} to blue, {} to green",
                before.len(),
                before.len() - before_to_green,
                before_to_green
            );

            assert_eq!(
                0,
                before_to_green,
                "Before switchover was initiated, {before_to_green} of {} connections reached a \
                 server other than the original blue one",
                before.len()
            );
        }
        None => log::warn!(
            "SWITCHOVER_INITIATED was never observed; skipping the pre-switchover routing check"
        ),
    }

    let after: Vec<_> = verifications
        .iter()
        .filter(|v| v.offset_ms > in_progress_ms)
        .collect();
    let to_old_blue: Vec<_> = after.iter().filter(|v| v.connected_to_blue).collect();
    let to_new: usize = after
        .iter()
        .filter(|v| v.error.is_none() && !v.connected_to_blue)
        .count();

    log::info!(
        "After SWITCHOVER_IN_PROGRESS ({in_progress_ms}ms): {} total, {} to old blue, {} to new host",
        after.len(),
        to_old_blue.len(),
        to_new
    );

    if !to_old_blue.is_empty() {
        let detail: Vec<String> = to_old_blue
            .iter()
            .take(5)
            .map(|v| {
                format!(
                    "  at +{}ms via {}: {}",
                    v.offset_ms,
                    v.endpoint,
                    v.connected_host.as_deref().unwrap_or("?")
                )
            })
            .collect();
        panic!(
            "Wrapper connected to the old blue cluster {} time(s) after switchover started:\n{}",
            to_old_blue.len(),
            detail.join("\n")
        );
    }

    assert!(
        to_new > 0,
        "Expected at least one successful connection to the new host after \
         SWITCHOVER_IN_PROGRESS, but found none"
    );
}

/// The wrapper must have observed the switchover itself. Without this the suite can pass
/// while the plugin is entirely inactive, because a cluster endpoint is repointed by DNS
/// and connections follow the new server whether or not the wrapper does anything.
fn assert_wrapper_engaged(results: &BlueGreenResults) {
    let highest = *results.wrapper_highest_phase.lock();

    match highest {
        Some(phase) if phase >= BlueGreenPhase::Switchover => {
            log::info!("Wrapper engagement assertion passed: highest published phase {phase:?}")
        }
        other => panic!(
            "The wrapper never observed the switchover. Highest published phase was {other:?}, \
             expected at least {:?}. The plugin applied no routing, so any movement of \
             connections to the new server was caused by DNS alone and the routing assertions \
             below prove nothing about the wrapper.",
            BlueGreenPhase::Switchover
        ),
    }
}

/// A connection opened before the switchover must not serve traffic afterwards. The wrapper
/// closes it on next use and reports why, which is what keeps reads and writes off a cluster
/// that has been retired. `bg_drop_blue_connections` is on by default, so this is the behaviour
/// an ordinary deployment gets.
fn assert_idle_blue_connection_was_dropped(results: &BlueGreenResults) {
    const STALE_MARKER: &str = "moved this host off the blue cluster";

    let probe = results.idle_blue_probe.lock();
    let Some(probe) = probe.as_ref() else {
        panic!(
            "The idle blue connection never issued its probe, so the stale-connection drop was \
             not exercised. This means the switchover never reported completion while the test \
             was still running"
        );
    };

    let Some(error) = probe.error.as_deref() else {
        panic!(
            "The connection opened before the switchover still answered a query at \
             +{}ms, after the switchover completed. It is attached to the retired blue \
             cluster, so reads and writes are being served from a cluster that no longer \
             takes traffic",
            probe.offset_ms
        );
    };

    assert!(
        error.contains(STALE_MARKER),
        "The idle blue connection failed at +{}ms, but not through the wrapper's \
         stale-connection check, so the drop cannot be attributed to the plugin: {error}",
        probe.offset_ms
    );

    log::info!(
        "Idle-connection assertion passed: the wrapper closed the pre-switchover connection \
         on first use at +{}ms",
        probe.offset_ms
    );
}

/// A green endpoint must accept connections before the switchover starts.
///
/// What happens after its DNS record is withdrawn is reported, not asserted: removal
/// propagates through resolver caches on its own schedule.
fn check_green_endpoints(results: &BlueGreenResults) {
    const REJECT_MARKER: &str = "endpoint is no longer valid";

    let attempts = results.green_connect_attempts.lock();
    if attempts.is_empty() {
        log::warn!(
            "No green connect attempts recorded (no green endpoints were discovered); \
             skipping the green endpoint assertion"
        );
        return;
    }

    match results.earliest_status("INITIATED") {
        Some(initiated_ms) => {
            // An attempt only counts as pre-switchover if it also finished before the
            // transition; one still in flight can fail for switchover reasons.
            let before: Vec<_> = attempts
                .iter()
                .filter(|a| a.end_offset_ms < initiated_ms)
                .collect();
            let first_failure = before
                .iter()
                .find(|a| a.error.is_some())
                .and_then(|a| a.error.as_deref());

            log::info!(
                "Before SWITCHOVER_INITIATED ({initiated_ms}ms): {} green connect attempts, \
                 {} failed",
                before.len(),
                before.iter().filter(|a| a.error.is_some()).count()
            );

            assert!(
                first_failure.is_none(),
                "Green endpoints must accept new connections before the switchover starts, \
                 but one failed: {}",
                first_failure.unwrap_or("unknown")
            );
        }
        None => log::warn!(
            "SWITCHOVER_INITIATED was never observed; skipping the pre-switchover green \
             connect check"
        ),
    }

    // Per endpoint, the point after which its green name no longer resolves.
    let removals: Vec<(String, u64)> = results
        .dns_green_removed_ms
        .lock()
        .iter()
        .filter_map(|(host, offset)| offset.map(|o| (host.clone(), o)))
        .collect();

    if removals.is_empty() {
        log::info!(
            "No green DNS removal was observed, so there is no window in which green \
             endpoints would be gone; nothing to report"
        );
        return;
    }

    let mut observed = 0usize;
    let mut still_served = 0usize;
    let mut rejected_by_plugin = 0usize;

    for (host, removed_ms) in &removals {
        let after: Vec<_> = attempts
            .iter()
            .filter(|a| &a.host == host && a.offset_ms > *removed_ms as u128)
            .collect();

        if after.is_empty() {
            continue;
        }

        observed += after.len();
        for attempt in &after {
            match attempt.error.as_deref() {
                None => {
                    still_served += 1;
                    log::warn!(
                        "Green endpoint {host} still served a new connection at +{}ms, {}ms \
                         after its name stopped resolving",
                        attempt.offset_ms,
                        attempt.offset_ms - *removed_ms as u128
                    );
                }
                Some(e) if e.contains(REJECT_MARKER) => rejected_by_plugin += 1,
                Some(_) => {}
            }
        }
    }

    log::info!(
        "Green endpoints after DNS removal: {observed} connect attempt(s), {still_served} still \
         served, {rejected_by_plugin} refused by the plugin's rejection rule"
    );
}

/// The switchover must actually disrupt a plain, unwrapped connection. Without this the
/// wrapper assertions cannot distinguish correct handling from an event that never reached
/// the client at all: surviving something that did not happen proves nothing.
fn assert_switchover_was_disruptive(results: &BlueGreenResults) {
    let direct_lost = results
        .direct_blue_lost_connection_ms
        .load(Ordering::Acquire);

    assert!(
        direct_lost > 0,
        "The direct, unwrapped connection to blue was never dropped, so the switchover did not \
         disrupt an ordinary client. Every wrapper assertion in this test is therefore vacuous"
    );

    let idle_lost = results
        .direct_blue_idle_lost_connection_ms
        .load(Ordering::Acquire);
    log::info!(
        "Disruption assertion passed: direct blue connection dropped at +{direct_lost}ms \
         (idle connection: {})",
        if idle_lost > 0 {
            format!("+{idle_lost}ms")
        } else {
            "not observed".to_string()
        }
    );
}

/// The connection opened before the switchover must stop working once the switchover starts.
/// Phase 2 of the execute task only begins after phase 1 breaks, so when the connection is
/// never disturbed the existing post-switchover assertion reports "wrapper never reconnected",
/// which points at recovery instead of at the connection still serving a retired cluster.
///
/// The cause is reported but not asserted. Whether the wrapper's stale-connection check or a
/// server-side disconnect terminates the loop first is a race: the execute loop holds a
/// long-running query most of the time, and an in-flight query fails on the socket before the
/// next call can reach the stale check.
fn assert_blue_connection_was_terminated(results: &BlueGreenResults, test_start: Instant) {
    const STALE_MARKER: &str = "moved this host off the blue cluster";

    let pre_times = results.wrapper_pre_switchover_execute_times.lock();
    if pre_times.is_empty() {
        panic!("No pre-switchover executions recorded — the blue execute loop never ran");
    }

    let Some(terminating) = pre_times.iter().rev().find(|t| t.error.is_some()) else {
        panic!(
            "The pre-switchover connection completed {} executions without ever failing, so it \
             was never taken off the blue cluster. Traffic would continue to be served from a \
             cluster that has been retired",
            pre_times.len()
        );
    };

    let error = terminating.error.as_deref().unwrap_or("unknown");
    // The call that broke can be long-running, so the failure is its end, not its start.
    let offset_ms = terminating.end_time.duration_since(test_start).as_millis();

    match results.latest_status("IN_PROGRESS") {
        Some(in_progress_ms) => assert!(
            offset_ms >= in_progress_ms,
            "The pre-switchover connection failed at +{offset_ms}ms, before \
             SWITCHOVER_IN_PROGRESS at +{in_progress_ms}ms, so the failure was not caused by \
             the switchover: {error}"
        ),
        None => log::warn!(
            "SWITCHOVER_IN_PROGRESS was never observed; skipping the timing check on the \
             blue connection termination"
        ),
    }

    if error.contains(STALE_MARKER) {
        log::info!(
            "Blue termination assertion passed: the wrapper closed the connection at \
             +{offset_ms}ms via its stale-connection check"
        );
    } else {
        log::warn!(
            "Blue termination assertion passed, but the connection was terminated at \
             +{offset_ms}ms by something other than the wrapper's stale-connection check, so \
             the stale drop was not exercised on this run: {error}"
        );
    }
}

fn assert_no_rollback(results: &BlueGreenResults) {
    if let Some(details) = results.rollback_details.lock().as_ref() {
        panic!("Blue/Green deployment rollback detected: {details}");
    }

    let statuses: Vec<String> = results
        .status_observations
        .lock()
        .iter()
        .map(|o| o.status.clone())
        .collect();

    for status in &statuses {
        assert!(
            !status.to_lowercase().contains("rollback"),
            "Blue/Green deployment rollback reported in status: {status}"
        );
    }

    log::info!(
        "Rollback assertion passed: no phase regression observed, {} status transitions clean",
        statuses.len()
    );
}

fn assert_no_post_switchover_failures(results: &BlueGreenResults, test_start: Instant) {
    let post_times = results.wrapper_post_switchover_execute_times.lock();

    if post_times.is_empty() {
        panic!("No post-switchover executions recorded — wrapper never reconnected");
    }

    // Operations that began once the deployment reported completion must all have
    // succeeded. Failures while the switchover is still in flight are expected, so the
    // completion time is the boundary rather than a fixed number of trailing samples.
    let completed_ms = results.switchover_completed_ms.load(Ordering::Acquire);
    if completed_ms == 0 {
        panic!(
            "Switchover completion time was never recorded, so post-switchover recovery \
             cannot be evaluated"
        );
    }

    let offset_of = |t: &TimeHolder| t.start_time.duration_since(test_start).as_millis() as u64;

    let describe = |failures: &[&TimeHolder]| -> String {
        failures
            .iter()
            .take(5)
            .map(|t| {
                format!(
                    "  at +{}ms ({}ms): {}",
                    offset_of(t) as i64 - completed_ms as i64,
                    t.duration_ms(),
                    t.error.as_deref().unwrap_or("unknown")
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    };

    let after_exec: Vec<&TimeHolder> = post_times
        .iter()
        .filter(|t| offset_of(t) >= completed_ms)
        .collect();
    let failed_exec: Vec<&TimeHolder> = after_exec
        .iter()
        .copied()
        .filter(|t| t.error.is_some())
        .collect();

    let connect_times = results.wrapper_connect_times.lock();
    let after_connect: Vec<&TimeHolder> = connect_times
        .iter()
        .filter(|t| offset_of(t) >= completed_ms)
        .collect();
    let failed_connect: Vec<&TimeHolder> = after_connect
        .iter()
        .copied()
        .filter(|t| t.error.is_some())
        .collect();

    if !failed_connect.is_empty() {
        panic!(
            "Found {} unsuccessful wrapper connections after switchover completed:\n{}",
            failed_connect.len(),
            describe(&failed_connect)
        );
    }

    if !failed_exec.is_empty() {
        panic!(
            "Found {} unsuccessful wrapper executions after switchover completed:\n{}",
            failed_exec.len(),
            describe(&failed_exec)
        );
    }

    assert!(
        !after_connect.is_empty(),
        "Expected at least one wrapper connection after switchover completed, but found none"
    );
    assert!(
        !after_exec.is_empty(),
        "Expected at least one wrapper execution after switchover completed, but found none"
    );

    let transitional = post_times.len() - after_exec.len();
    log::info!(
        "Post-switchover assertion passed: {} connections and {} executions after completion, \
         all successful ({} transitional executions before completion ignored)",
        after_connect.len(),
        after_exec.len(),
        transitional
    );
}
