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

//! Failover performance test.
//!
//! Measures the time from a network stall on `instances[0]` to the error the
//! wrapper returns once failover has finished. A `sleep(600)` query runs with
//! `failover_mode=strict_reader` and `socket_timeout`. After a delay, Toxiproxy
//! stalls the instance without closing the socket, so only `socket_timeout` can
//! end the query.
//!
//! `socket_timeout` counts from the start of the query, so a delay at or past it
//! times the query out before the stall. That sample is recorded as 0 ms.
//!
//! Gated on `PERFORMANCE`, `NETWORK_OUTAGES_ENABLED` and `FAILOVER_SUPPORTED`,
//! so it runs only in the performance cells. It toggles Toxiproxy only and never
//! triggers an RDS failover.
//!
//! Environment:
//! - `REPEAT_TIMES`: samples per delay (default 5).
//! - `INTER_ITERATION_SLEEP`: seconds to rest before each sample, so monitors
//!   recover from the previous outage (default 15).
//! - `PERF_RESULTS_DIR`: where the CSV and markdown reports go, as a container
//!   path (default `test/integration/host/build/reports/performance`).

mod common;

use std::path::PathBuf;
use std::pin::pin;
use std::time::{Duration, Instant};

use aws_rust_integration_tests::aurora_util::AuroraTestUtility;
use aws_rust_integration_tests::toxiproxy::ProxyRegistry;
use aws_rust_integration_tests::{
    BoxError, DatabaseEngine, DatabaseEngineDeployment, Target, TestDriver,
    TestEnvironmentFeatures, TestEnvironmentInfo, allowed_drivers, failover_conn_str,
    install_proxied_host_hook, instance_id_sql, proxied_host_pattern, require_deployment_any,
    require_feature, skip_for_feature,
};
use common::{ProxiedTls, TestApp, TestConn, classify};

/// Wrapper services for one driver. One `App` serves every sample, so caches
/// and monitors persist as they would in a long-lived application.
type PerfApp = TestApp<ProxiedTls>;
type PerfConn = TestConn<ProxiedTls>;

/// Delay between starting the sleep query and stalling the network.
const OUTAGE_DELAYS_MS: [u64; 6] = [5_000, 10_000, 15_000, 20_000, 25_000, 30_000];
/// `socket_timeout` values to measure, in seconds.
const SOCKET_TIMEOUTS_SEC: [u64; 1] = [30];
/// Long enough that the query can only end by failing.
const SLEEP_QUERY_SECONDS: u32 = 600;
const CONNECT_TIMEOUT_MS: &str = "3000";
const FAILOVER_TIMEOUT_MS: u64 = 120_000;
/// Bounds the wait after the stall. Longer than the failover timeout, so the
/// plugin's own outcome arrives first.
const POST_CUT_TIMEOUT: Duration = Duration::from_millis(FAILOVER_TIMEOUT_MS + 30_000);
const CONNECT_ATTEMPTS: u32 = 10;
const CONNECT_RETRY_DELAY: Duration = Duration::from_secs(1);
const DEFAULT_REPEAT_TIMES: usize = 5;
const DEFAULT_INTER_ITERATION_SLEEP_SECS: u64 = 15;
const REPORT_LABEL: &str = "FailoverSocketTimeout";

// ===== Run context =====

struct PerfCtx {
    info: TestEnvironmentInfo,
    registry: ProxyRegistry,
    host_pattern: String,
    /// The real id of `instances[0]`, which keys its proxy.
    instance_id: String,
    /// The proxied endpoint of `instances[0]`.
    target: Target,
    /// Writer or reader, recorded because strict_reader failover from a writer
    /// is not the same path as from a reader.
    instance_role: &'static str,
    repeat_times: usize,
    rest: Duration,
}

/// Apply the guards and resolve everything the run needs, or `None` (logged)
/// to skip.
async fn setup(info: TestEnvironmentInfo) -> Option<PerfCtx> {
    let guards = [
        require_feature(&info, TestEnvironmentFeatures::Performance),
        require_feature(&info, TestEnvironmentFeatures::NetworkOutagesEnabled),
        require_feature(&info, TestEnvironmentFeatures::FailoverSupported),
        skip_for_feature(&info, TestEnvironmentFeatures::BlueGreenDeployment),
        require_deployment_any(
            &info,
            &[
                DatabaseEngineDeployment::Aurora,
                DatabaseEngineDeployment::RdsMultiAzCluster,
            ],
        ),
    ];
    if guards.into_iter().any(|g| g.skip_logged()) {
        return None;
    }
    let instance_count = info.database_info.instances.len();
    if instance_count < 2 {
        eprintln!("[skip] failover performance needs at least 2 instances, got {instance_count}");
        return None;
    }

    install_proxied_host_hook();
    let registry = ProxyRegistry::from_env_info(&info).expect("build proxy registry");
    let host_pattern = proxied_host_pattern(&info).expect("build proxied host pattern");
    let instance_id = info.database_info.instances[0].instance_id.clone();
    let target = Target::from_proxy_instance(&info, 0).expect("proxied target for instances[0]");

    let util = AuroraTestUtility::new(&info)
        .await
        .expect("build AuroraTestUtility");
    let writer = util.writer_instance_id().await.expect("resolve the writer");
    let instance_role = if writer.eq_ignore_ascii_case(&instance_id) {
        "writer"
    } else {
        "reader"
    };

    Some(PerfCtx {
        repeat_times: env_count("REPEAT_TIMES", DEFAULT_REPEAT_TIMES),
        rest: Duration::from_secs(env_count(
            "INTER_ITERATION_SLEEP",
            DEFAULT_INTER_ITERATION_SLEEP_SECS,
        )),
        info,
        registry,
        host_pattern,
        instance_id,
        target,
        instance_role,
    })
}

/// A positive integer environment variable, or `default` when it is unset.
///
/// **Panics** on a value that is set but is not a positive integer: falling back
/// silently would produce a report that does not match what was asked for.
fn env_count<T>(name: &str, default: T) -> T
where
    T: std::str::FromStr + PartialOrd + From<u8>,
{
    let Ok(raw) = std::env::var(name) else {
        return default;
    };
    match raw.trim().parse::<T>() {
        Ok(value) if value >= T::from(1) => value,
        _ => panic!("{name} must be a positive integer, got '{raw}'"),
    }
}

fn sleep_sql(engine: DatabaseEngine) -> String {
    match engine {
        DatabaseEngine::Pg => format!("SELECT pg_catalog.pg_sleep({SLEEP_QUERY_SECONDS})"),
        DatabaseEngine::Mysql => format!("SELECT sleep({SLEEP_QUERY_SECONDS})"),
    }
}

// ===== Measurement =====

/// Open a connection on `instances[0]`, retrying, and confirm it landed there.
async fn connect_to_instance(
    ctx: &PerfCtx,
    app: &PerfApp,
    conn_str: &str,
) -> Result<PerfConn, BoxError> {
    let mut last_error = String::new();
    for attempt in 1..=CONNECT_ATTEMPTS {
        match app.connect(conn_str).await {
            Ok(mut conn) => {
                let id_sql = instance_id_sql(ctx.info.request.engine, ctx.info.request.deployment)
                    .ok_or("no instance-id query for this deployment")?;
                let landed = conn
                    .fetch_instance_id(id_sql)
                    .await
                    .map_err(|e| format!("instance-id query: {e}"))?;
                if !landed.eq_ignore_ascii_case(&ctx.instance_id) {
                    return Err(format!(
                        "connected to '{landed}', expected instances[0] '{}'",
                        ctx.instance_id
                    )
                    .into());
                }
                return Ok(conn);
            }
            Err(e) => {
                last_error = e.to_string();
                log::warn!("[perf] connect attempt {attempt}/{CONNECT_ATTEMPTS} failed: {e}");
                if attempt < CONNECT_ATTEMPTS {
                    tokio::time::sleep(CONNECT_RETRY_DELAY).await;
                }
            }
        }
    }
    Err(format!(
        "could not connect to instances[0] after {CONNECT_ATTEMPTS} attempts: {last_error}"
    )
    .into())
}

/// One sample: run the sleep query, stall `instances[0]` after `delay`, and
/// time the stall to the wrapper's error, or 0 ms if the query fails first.
///
/// The query is not polled while the stall is applied, so its error cannot be
/// observed before `cut_done`.
async fn measure_once(
    ctx: &PerfCtx,
    app: &PerfApp,
    conn_str: &str,
    delay: Duration,
) -> Result<Duration, BoxError> {
    let mut conn = connect_to_instance(ctx, app, conn_str).await?;
    let sql = sleep_sql(ctx.info.request.engine);
    let mut query = pin!(conn.execute(&sql));

    tokio::select! {
        result = &mut query => {
            return match result {
                Ok(()) => Err("sleep query returned before the outage started".into()),
                Err(e) => {
                    log::warn!(
                        "[perf] sleep query failed before the outage started, recording 0 ms \
                         (failover outcome {:?}): {e}",
                        classify(&e)
                    );
                    Ok(Duration::ZERO)
                }
            };
        }
        () = tokio::time::sleep(delay) => {}
    }

    let cut_started = Instant::now();
    ctx.registry
        .stall_connectivity(&ctx.instance_id)
        .await
        .map_err(|e| format!("stall proxy for '{}': {e}", ctx.instance_id))?;
    let cut_done = Instant::now();
    log::info!(
        "[perf] outage started; stalling the proxy took {} ms",
        cut_done.duration_since(cut_started).as_millis()
    );

    let outcome = tokio::time::timeout(POST_CUT_TIMEOUT, &mut query).await;
    let error_at = Instant::now();
    match outcome {
        Err(_elapsed) => Err(format!(
            "no error within {} s of the outage",
            POST_CUT_TIMEOUT.as_secs()
        )
        .into()),
        Ok(Ok(())) => Err("sleep query succeeded after the outage".into()),
        Ok(Err(e)) => {
            let elapsed = error_at.duration_since(cut_done);
            log::info!(
                "[perf] error after {} ms, failover outcome {:?}: {e}",
                elapsed.as_millis(),
                classify(&e)
            );
            Ok(elapsed)
        }
    }
}

/// Every sample for one driver at one delay, or the first failure.
async fn measure_delay(
    ctx: &PerfCtx,
    app: &PerfApp,
    conn_str: &str,
    delay_ms: u64,
) -> Result<Vec<Duration>, BoxError> {
    let mut samples = Vec::with_capacity(ctx.repeat_times);
    for iteration in 1..=ctx.repeat_times {
        ctx.registry
            .enable_all_connectivity_strict()
            .await
            .map_err(|e| format!("restore connectivity before the sample: {e}"))?;
        log::info!(
            "[perf] delay {delay_ms} ms, iteration {iteration}/{}: resting {} s",
            ctx.repeat_times,
            ctx.rest.as_secs()
        );
        tokio::time::sleep(ctx.rest).await;

        let result = measure_once(ctx, app, conn_str, Duration::from_millis(delay_ms)).await;
        // Restore before reporting a failure, so a stalled proxy cannot leak
        // into whatever runs next.
        ctx.registry.enable_all_connectivity().await;
        let elapsed = result.map_err(|e| format!("iteration {iteration}: {e}"))?;
        samples.push(elapsed);
    }
    Ok(samples)
}

// ===== Reporting =====

struct DelayStats {
    socket_timeout_sec: u64,
    delay_ms: u64,
    samples_ms: Vec<u128>,
}

impl DelayStats {
    fn min(&self) -> u128 {
        self.samples_ms.iter().copied().min().unwrap_or_default()
    }

    fn max(&self) -> u128 {
        self.samples_ms.iter().copied().max().unwrap_or_default()
    }

    /// Rounded to the nearest millisecond.
    fn avg(&self) -> u128 {
        let n = self.samples_ms.len() as u128;
        if n == 0 {
            return 0;
        }
        (self.samples_ms.iter().sum::<u128>() + n / 2) / n
    }
}

fn engine_label(engine: DatabaseEngine) -> &'static str {
    match engine {
        DatabaseEngine::Pg => "pg",
        DatabaseEngine::Mysql => "mysql",
    }
}

fn driver_label(driver: TestDriver) -> &'static str {
    match driver {
        TestDriver::TokioPostgres => "tokio-postgres",
        TestDriver::SqlxPostgres => "sqlx-postgres",
        TestDriver::SqlxMysql => "sqlx-mysql",
    }
}

fn results_dir() -> PathBuf {
    std::env::var("PERF_RESULTS_DIR")
        .ok()
        .filter(|dir| !dir.trim().is_empty() && dir != "null")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../host/build/reports/performance"
            ))
        })
}

fn csv_report(stats: &[DelayStats]) -> String {
    let mut out = String::from("SocketTimeoutSec,NetworkOutageDelayMs,MinMs,MaxMs,AvgMs\n");
    for s in stats {
        out.push_str(&format!(
            "{},{},{},{},{}\n",
            s.socket_timeout_sec,
            s.delay_ms,
            s.min(),
            s.max(),
            s.avg()
        ));
    }
    out
}

fn markdown_table(name: &str, stats: &[DelayStats]) -> String {
    let mut out = format!(
        "**{name}**\n\n\
         | SocketTimeoutSec | NetworkOutageDelayMs | MinMs | MaxMs | AvgMs |\n\
         |------------------|----------------------|-------|-------|-------|\n"
    );
    for s in stats {
        out.push_str(&format!(
            "| {} | {} | {} | {} | {} |\n",
            s.socket_timeout_sec,
            s.delay_ms,
            s.min(),
            s.max(),
            s.avg()
        ));
    }
    out
}

fn markdown_report(ctx: &PerfCtx, driver: TestDriver, name: &str, stats: &[DelayStats]) -> String {
    let mut out = markdown_table(name, stats);
    out.push_str(&format!(
        "\nEngine: {} {}.\n\
         Driver: {}.\n\
         Instances: {}.\n\
         Cut instance: `{}` ({}).\n\
         Outage: Toxiproxy `bandwidth` toxics at rate 0 (stall, socket left open).\n\
         Workload: one `sleep({SLEEP_QUERY_SECONDS})` query per sample; 0 ms means it timed out before the stall.\n\
         Samples per row: {}, rest {} s.\n\
         Properties: `wrapper_plugins=failover`, `failover_mode=strict_reader`, \
         `failover_timeout_ms={FAILOVER_TIMEOUT_MS}`, `connect_timeout={CONNECT_TIMEOUT_MS}`, \
         `socket_timeout` = SocketTimeoutSec x 1000.\n\
         \n| SocketTimeoutSec | NetworkOutageDelayMs | SamplesMs |\n|---|---|---|\n",
        engine_label(ctx.info.request.engine),
        ctx.info
            .database_engine_version
            .as_deref()
            .unwrap_or("unknown version"),
        driver_label(driver),
        ctx.info.database_info.instances.len(),
        ctx.instance_id,
        ctx.instance_role,
        ctx.repeat_times,
        ctx.rest.as_secs(),
    ));
    for s in stats {
        let samples: Vec<String> = s.samples_ms.iter().map(u128::to_string).collect();
        out.push_str(&format!(
            "| {} | {} | {} |\n",
            s.socket_timeout_sec,
            s.delay_ms,
            samples.join(", ")
        ));
    }
    out
}

fn write_reports(
    ctx: &PerfCtx,
    driver: TestDriver,
    stats: &[DelayStats],
) -> Result<PathBuf, BoxError> {
    let name = format!(
        "{REPORT_LABEL}_Db_{}_Driver_{}_Instances_{}_failover",
        engine_label(ctx.info.request.engine),
        driver_label(driver),
        ctx.info.database_info.instances.len(),
    );
    let dir = results_dir();
    std::fs::create_dir_all(&dir)?;
    std::fs::write(dir.join(format!("{name}.csv")), csv_report(stats))?;
    let markdown = markdown_report(ctx, driver, &name, stats);
    std::fs::write(dir.join(format!("{name}.md")), &markdown)?;
    println!("{markdown}");
    Ok(dir)
}

// ===== Test =====

#[tokio::test]
async fn performance_failover_time() {
    let Some(ctx) = setup(common::env_info()).await else {
        return;
    };
    ctx.registry
        .enable_all_connectivity_strict()
        .await
        .expect("restore connectivity before the run");

    for driver in allowed_drivers(&ctx.info) {
        log::info!(
            "[perf] driver {driver:?}, cutting instances[0] '{}' ({})",
            ctx.instance_id,
            ctx.instance_role
        );
        // Completed rows are reported even when a later one fails, so a long run
        // that breaks near the end still leaves its numbers behind.
        let mut stats = Vec::with_capacity(SOCKET_TIMEOUTS_SEC.len() * OUTAGE_DELAYS_MS.len());
        let mut failure = None;
        'socket_timeouts: for socket_timeout_sec in SOCKET_TIMEOUTS_SEC {
            let socket_timeout_ms = (socket_timeout_sec * 1000).to_string();
            let conn_str = failover_conn_str(
                driver,
                &ctx.target,
                &ctx.host_pattern,
                "failover",
                &[
                    ("connect_timeout", CONNECT_TIMEOUT_MS),
                    ("socket_timeout", &socket_timeout_ms),
                    ("failover_timeout_ms", &FAILOVER_TIMEOUT_MS.to_string()),
                    ("failover_mode", "strict_reader"),
                    ("cluster_id", "test-cluster-id"),
                ],
            );
            // A fresh App per socket timeout: monitors take `socket_timeout` from the
            // properties they are created with, and the App caches them.
            let app = PerfApp::proxied(driver);
            for delay_ms in OUTAGE_DELAYS_MS {
                log::info!(
                    "[perf] {driver:?}: socket_timeout {socket_timeout_sec} s, delay {delay_ms} ms"
                );
                match measure_delay(&ctx, &app, &conn_str, delay_ms).await {
                    Ok(samples) => stats.push(DelayStats {
                        socket_timeout_sec,
                        delay_ms,
                        samples_ms: samples.iter().map(Duration::as_millis).collect(),
                    }),
                    Err(e) => {
                        failure = Some(format!(
                            "{driver:?}, socket_timeout {socket_timeout_sec} s, delay {delay_ms} ms: {e}"
                        ));
                        break 'socket_timeouts;
                    }
                }
            }
        }

        if !stats.is_empty() {
            let dir = write_reports(&ctx, driver, &stats).expect("write performance reports");
            log::info!("[perf] reports for {driver:?} written to {}", dir.display());
        }
        if let Some(failure) = failure {
            panic!("{failure}");
        }
    }
}

/// Unit tests for the report math; they need no environment.
#[cfg(test)]
mod tests {
    use super::*;

    fn stats(samples_ms: &[u128]) -> DelayStats {
        DelayStats {
            socket_timeout_sec: 5,
            delay_ms: 10_000,
            samples_ms: samples_ms.to_vec(),
        }
    }

    #[test]
    fn stats_report_min_max_and_rounded_average() {
        let s = stats(&[1734, 1859, 1800, 1801]);
        assert_eq!((s.min(), s.max(), s.avg()), (1734, 1859, 1799));

        assert_eq!(stats(&[1, 2]).avg(), 2, "a half rounds up");
    }

    #[test]
    fn csv_reports_the_socket_timeout() {
        let csv = csv_report(&[stats(&[100, 300])]);
        assert_eq!(
            csv,
            "SocketTimeoutSec,NetworkOutageDelayMs,MinMs,MaxMs,AvgMs\n5,10000,100,300,200\n"
        );
    }
}
