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

//! Blue/green monitor lifecycle tests, and the fixtures shared with the sibling test
//! modules.
//!
//! The fixtures live here rather than in each module's inline `mod tests` because an
//! inline test module is private to its own file: `monitor.rs` and `status_provider.rs`
//! cannot see each other's helpers, and all three need the same monitor config. They
//! are `pub(crate)` so those modules can reach them as `super::super::tests::*`.

#![cfg(test)]

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;

use super::*;
use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::DatabaseDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::host_list_provider::{MonitoringConnectFn, MonitoringConnection};
use crate::properties::Properties;

// ─── Shared fixtures ────────────────────────────────────────────────────────

/// Poll interval used by every fixture config, short enough that a test can observe
/// several cycles without a long sleep.
pub(crate) const TEST_INTERVAL: Duration = Duration::from_millis(100);

/// Accepts every report and does nothing with it.
pub(crate) struct NoOpStatusProvider;

#[async_trait]
impl StatusProvider for NoOpStatusProvider {
    async fn prepare_status(
        &self,
        _role: BlueGreenRole,
        _status: &InterimBlueGreenStatus,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
}

/// Counts the reports it receives, so a test can tell whether a loop is polling.
pub(crate) struct CountingStatusProvider {
    count: Arc<AtomicUsize>,
}

#[async_trait]
impl StatusProvider for CountingStatusProvider {
    async fn prepare_status(
        &self,
        _role: BlueGreenRole,
        _status: &InterimBlueGreenStatus,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.count.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Never returns, so a test can exercise the shutdown timeout and its abort path.
pub(crate) struct BlockingStatusProvider;

#[async_trait]
impl StatusProvider for BlockingStatusProvider {
    async fn prepare_status(
        &self,
        _role: BlueGreenRole,
        _status: &InterimBlueGreenStatus,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        tokio::time::sleep(Duration::from_secs(60)).await;
        Ok(())
    }
}

/// A healthy connection that reports the status table as present and empty.
pub(crate) struct NoOpMonitorConnection;

#[async_trait]
impl MonitorConnection for NoOpMonitorConnection {
    async fn is_valid(&self) -> bool {
        true
    }

    async fn close(&mut self) {}

    async fn is_status_available(&self) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        Ok(true)
    }

    async fn query_status(&self) -> Result<Vec<StatusRowData>, StatusQueryError> {
        Ok(vec![])
    }
}

pub(crate) fn noop_connect_fn() -> MonitorConnectFn {
    Arc::new(|_host: &HostSpec, _iam_host: Option<&str>| {
        Box::pin(async { Ok(Box::new(NoOpMonitorConnection) as Box<dyn MonitorConnection>) })
    })
}

/// What one recorded connect attempt was asked to do: the host to dial, and the host
/// to generate an authentication token for.
pub(crate) type RecordedAttempt = (String, Option<String>);

/// Records the host dialed and the token host named for it, and refuses every
/// attempt so a caller reaches the end of its candidate list.
pub(crate) fn recording_connect_fn(seen: Arc<Mutex<Vec<RecordedAttempt>>>) -> MonitorConnectFn {
    Arc::new(move |host: &HostSpec, iam_host: Option<&str>| {
        seen.lock()
            .push((host.host.clone(), iam_host.map(str::to_string)));
        Box::pin(async {
            Err::<Box<dyn MonitorConnection>, Box<dyn std::error::Error + Send + Sync>>(
                "refused".into(),
            )
        })
    })
}

/// Always fails. Topology refresh is not what these tests are about, and failing
/// keeps the monitor from reaching for a real `RdsHostListProvider`.
pub(crate) fn noop_monitoring_connect_fn() -> MonitoringConnectFn {
    Arc::new(|_host: HostSpec, _props: Properties| {
        Box::pin(async { Err(PluginError::configuration("noop monitoring connect")) })
            as Pin<
                Box<
                    dyn std::future::Future<
                            Output = Result<Box<dyn MonitoringConnection>, PluginError>,
                        > + Send,
                >,
            >
    })
}

pub(crate) fn test_core_services() -> Arc<CoreServicesContainer> {
    Arc::new(CoreServicesContainer::new())
}

/// A config wired to `status_provider`, with all three interval rates set to
/// `TEST_INTERVAL` so the effective delay does not depend on the rate under test.
pub(crate) fn monitor_config(
    role: BlueGreenRole,
    status_provider: Arc<dyn StatusProvider>,
) -> BlueGreenMonitorConfig {
    BlueGreenMonitorConfig {
        role,
        interval_map: StatusCheckIntervalMap::new(TEST_INTERVAL, TEST_INTERVAL, TEST_INTERVAL),
        shutdown_timeout: Duration::from_secs(5),
        connection_timeout: Duration::from_secs(1),
        status_query_timeout: Duration::from_secs(1),
        topology_query_timeout: Duration::from_secs(1),
        status_provider,
        connection_provider: noop_connect_fn(),
        database_dialect: DatabaseDialect::Unknown,
        initial_hosts: vec![],
        props: Properties::new(),
        collect_ip_addresses: false,
        collect_topology: false,
        use_ip_address: false,
        bgd_id: String::new(),
        monitoring_connect_fn: noop_monitoring_connect_fn(),
        core_services: test_core_services(),
    }
}

pub(crate) fn noop_monitor_config(role: BlueGreenRole) -> BlueGreenMonitorConfig {
    monitor_config(role, Arc::new(NoOpStatusProvider))
}

pub(crate) fn counting_monitor_config(
    role: BlueGreenRole,
    count: Arc<AtomicUsize>,
) -> BlueGreenMonitorConfig {
    monitor_config(role, Arc::new(CountingStatusProvider { count }))
}

pub(crate) fn blocking_monitor_config(shutdown_timeout: Duration) -> BlueGreenMonitorConfig {
    let mut config = monitor_config(BlueGreenRole::Source, Arc::new(BlockingStatusProvider));
    config.shutdown_timeout = shutdown_timeout;
    config
}

// ─── Lifecycle tests ────────────────────────────────────────────────────────

/// Long enough for several poll cycles at `TEST_INTERVAL`.
const SEVERAL_CYCLES: Duration = Duration::from_millis(350);

fn counting_monitor() -> (BlueGreenStatusMonitor, Arc<AtomicUsize>) {
    let count = Arc::new(AtomicUsize::new(0));
    let config = counting_monitor_config(BlueGreenRole::Source, Arc::clone(&count));
    (BlueGreenStatusMonitor::new(config).unwrap(), count)
}

#[tokio::test]
async fn test_full_lifecycle() {
    let monitor = BlueGreenStatusMonitor::new(noop_monitor_config(BlueGreenRole::Source)).unwrap();
    assert!(!monitor.is_running());
    monitor.start().unwrap();
    assert!(monitor.is_running());
    monitor.stop().await;
    assert!(!monitor.is_running());
}

#[tokio::test]
async fn test_double_start_returns_error() {
    let monitor = BlueGreenStatusMonitor::new(noop_monitor_config(BlueGreenRole::Source)).unwrap();
    monitor.start().unwrap();
    let result = monitor.start();
    assert!(matches!(result, Err(BlueGreenMonitorError::AlreadyStarted)));
    monitor.stop().await;
}

#[tokio::test]
async fn test_stop_on_unstarted_succeeds() {
    let monitor = BlueGreenStatusMonitor::new(noop_monitor_config(BlueGreenRole::Source)).unwrap();
    monitor.stop().await;
    assert!(!monitor.is_running());
}

#[tokio::test]
async fn test_shutdown_timeout_triggers_abort() {
    let monitor =
        BlueGreenStatusMonitor::new(blocking_monitor_config(Duration::from_millis(200))).unwrap();
    monitor.start().unwrap();
    assert!(monitor.is_running());

    tokio::time::sleep(Duration::from_millis(150)).await;

    let start = tokio::time::Instant::now();
    monitor.stop().await;
    let elapsed = start.elapsed();

    assert!(!monitor.is_running());
    assert!(
        elapsed < Duration::from_secs(1),
        "stop() should complete within the shutdown timeout, took {:?}",
        elapsed
    );
}

// ─── Cancellation actually reaches the loop ─────────────────────────────────

// `is_running` reports a flag; that a stopped monitor has genuinely stopped polling
// is a separate claim, and the one that matters.
#[tokio::test]
async fn a_stopped_monitor_no_longer_polls() {
    let (monitor, count) = counting_monitor();
    monitor.start().unwrap();
    tokio::time::sleep(SEVERAL_CYCLES).await;

    let while_running = count.load(Ordering::SeqCst);
    assert!(
        while_running >= 1,
        "expected the loop to report at least once, got {while_running}"
    );

    monitor.stop().await;
    let at_stop = count.load(Ordering::SeqCst);

    tokio::time::sleep(SEVERAL_CYCLES).await;
    assert_eq!(
        count.load(Ordering::SeqCst),
        at_stop,
        "a stopped monitor must not report again"
    );
}

// The loop task holds its own `Arc<MonitorState>`, so once the owning provider is
// gone nothing else can reach it. Dropping the handle has to be enough to stop it,
// otherwise it polls for the lifetime of the process.
#[tokio::test]
async fn dropping_the_monitor_stops_the_loop() {
    let (monitor, count) = counting_monitor();
    monitor.start().unwrap();
    tokio::time::sleep(SEVERAL_CYCLES).await;

    assert!(
        count.load(Ordering::SeqCst) >= 1,
        "expected the loop to report before being dropped"
    );

    drop(monitor);

    // Give the loop a cycle to observe the cancellation and wind down.
    tokio::time::sleep(SEVERAL_CYCLES).await;
    let after_drop = count.load(Ordering::SeqCst);

    tokio::time::sleep(SEVERAL_CYCLES).await;
    assert_eq!(
        count.load(Ordering::SeqCst),
        after_drop,
        "the loop must stop once the monitor is dropped"
    );
}

// A `CancellationToken` cannot be un-cancelled, so a monitor that shares one token
// across runs reports a successful restart and then exits on its first iteration.
#[tokio::test]
async fn a_restarted_monitor_resumes_polling() {
    let (monitor, count) = counting_monitor();

    monitor.start().unwrap();
    tokio::time::sleep(SEVERAL_CYCLES).await;
    monitor.stop().await;

    let at_stop = count.load(Ordering::SeqCst);
    assert!(at_stop >= 1, "expected reports during the first run");

    monitor.start().unwrap();
    assert!(monitor.is_running());
    tokio::time::sleep(SEVERAL_CYCLES).await;

    assert!(
        count.load(Ordering::SeqCst) > at_stop,
        "a restarted monitor must resume reporting, count stayed at {at_stop}"
    );

    monitor.stop().await;
    assert!(!monitor.is_running());
}

// Repeated cycles must leave the flag agreeing with the loop, and each restart must
// still reject a concurrent second start.
#[tokio::test]
async fn repeated_start_stop_cycles_keep_the_running_flag_consistent() {
    let (monitor, count) = counting_monitor();

    for cycle in 0..3 {
        let before = count.load(Ordering::SeqCst);

        monitor.start().unwrap();
        assert!(monitor.is_running(), "cycle {cycle}: should be running");
        assert!(
            matches!(monitor.start(), Err(BlueGreenMonitorError::AlreadyStarted)),
            "cycle {cycle}: a second start must be rejected"
        );

        tokio::time::sleep(SEVERAL_CYCLES).await;
        monitor.stop().await;

        assert!(!monitor.is_running(), "cycle {cycle}: should be stopped");
        assert!(
            count.load(Ordering::SeqCst) > before,
            "cycle {cycle}: the run should have reported at least once"
        );
    }
}
