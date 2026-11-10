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

//! The failover test bodies, shared by every plugin that implements failover.
//!
//! Two plugins must satisfy the same contract on an ordinary Aurora or
//! multi-AZ cluster: the plain failover plugin, and the global-database plugin
//! configured with no global database in sight. The second claim only holds if
//! it is checked with the same assertions as the first, so the bodies are
//! written once here and each test binary instantiates them with a
//! [`Variant`], which changes only the plugin code and how a failover mode is
//! spelled as connection properties. No assertion is variant-dependent.
//!
//! Each binary declares its own `#[tokio::test]` wrappers rather than
//! generating them, so every test name is greppable where it runs.

use std::time::Duration;

use aws_rust_integration_tests::aurora_util::{self, AuroraTestUtility};
use aws_rust_integration_tests::{
    ACTIVE_HOME_FAILOVER_MODE, DatabaseEngineDeployment, FailoverKind, INACTIVE_HOME_FAILOVER_MODE,
    Target, TestDriver, TestEnvironmentFeatures, TestEnvironmentInfo, allowed_drivers,
    failover_conn_str, install_proxied_host_hook, instance_id_sql, proxied_host_pattern,
    rds_proxy_shaped_target, require_deployment_any, require_feature, skip_for_feature,
    toxiproxy::ProxyRegistry,
};

use super::{ProxiedTls, TestApp, TestConn, TestError, classify};

/// The shared connection wrapper, bound to the **proxied** TLS connector: a
/// Toxiproxy endpoint answers to `<real-host>.proxied`, a name no certificate
/// carries.
type FoApp = TestApp<ProxiedTls>;
type FoConn = TestConn<ProxiedTls>;
type FoError = TestError;

// ===== Variants =====

/// Which failover plugin a run exercises.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Variant {
    /// The plain failover plugin, driven by `failoverMode`.
    Failover,
    /// The global-database failover plugin on a cluster that is *not* part of a
    /// global database, driven by its two home-relative mode properties.
    GdbFailover,
}

/// A failover mode stated independently of how a plugin spells it. Only the
/// three the plain plugin has, since the global plugin's region-relative modes
/// have no meaning on a single-region cluster. Private, like
/// [`Variant::mode_props`]: the bodies select a mode, never their callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    StrictWriter,
    StrictReader,
    ReaderOrWriter,
}

impl Variant {
    /// The `wrapperPlugins` value.
    fn plugins(self) -> &'static str {
        match self {
            Variant::Failover => "failover",
            Variant::GdbFailover => "gdbFailover",
        }
    }

    /// Log prefix, so an interleaved container log says which plugin produced a
    /// line.
    fn label(self) -> &'static str {
        match self {
            Variant::Failover => "failover",
            Variant::GdbFailover => "gdb-failover-aurora",
        }
    }

    /// Properties every connection carries before any per-test override. The
    /// global plugin pins both mode properties and adds a contradictory
    /// `failoverMode` decoy, so a plugin that consulted it would fail loudly.
    /// `failoverHomeRegion` is absent: the home region comes from the endpoint.
    fn baseline_props(self) -> Vec<(&'static str, &'static str)> {
        match self {
            Variant::Failover => vec![],
            Variant::GdbFailover => {
                let mut props = self.mode_props(Mode::StrictWriter);
                props.push(("failoverMode", "strict-reader"));
                props
            }
        }
    }

    /// How this plugin spells `mode` as connection properties. The global
    /// plugin sets both halves alike: on a single-region cluster the writer is
    /// always in the only region, so which half is in force cannot vary.
    fn mode_props(self, mode: Mode) -> Vec<(&'static str, &'static str)> {
        match self {
            Variant::Failover => {
                let value = match mode {
                    Mode::StrictWriter => "strict-writer",
                    Mode::StrictReader => "strict-reader",
                    Mode::ReaderOrWriter => "reader-or-writer",
                };
                vec![("failoverMode", value)]
            }
            Variant::GdbFailover => {
                let value = match mode {
                    Mode::StrictWriter => "strict-writer",
                    Mode::StrictReader => "strict-home-reader",
                    Mode::ReaderOrWriter => "home-reader-or-writer",
                };
                vec![
                    (ACTIVE_HOME_FAILOVER_MODE, value),
                    (INACTIVE_HOME_FAILOVER_MODE, value),
                ]
            }
        }
    }
}

/// Merge a variant's baseline properties with a test's overrides, letting the
/// test win on any key it sets. Without de-duplication a duplicated mode
/// property would leave it to chance which one the wrapper honours.
fn merge_props<'a>(
    baseline: &[(&'a str, &'a str)],
    extra: &[(&'a str, &'a str)],
) -> Vec<(&'a str, &'a str)> {
    let mut out: Vec<(&'a str, &'a str)> = extra.to_vec();
    for (key, value) in baseline {
        if !out.iter().any(|(existing, _)| existing == key) {
            out.push((key, value));
        }
    }
    out
}

// ===== Timeouts =====

/// Outer guard for a failover query. Must exceed the `failoverTimeoutMs` in
/// effect (300s by default) so the plugin's own outcome surfaces instead of a
/// guard timeout. Tests wanting a fast failure shorten `failoverTimeoutMs`.
const FAILOVER_QUERY_TIMEOUT: Duration = Duration::from_secs(310);
/// A raised `failoverTimeoutMs` for cases that need Aurora extra time to
/// produce a reachable reader; [`SLOW_FAILOVER_QUERY_TIMEOUT`] guards it.
const SLOW_FAILOVER_TIMEOUT_MS: &str = "600000";
/// Outer guard for the tests that set [`SLOW_FAILOVER_TIMEOUT_MS`].
const SLOW_FAILOVER_QUERY_TIMEOUT: Duration = Duration::from_secs(610);
/// Bounded outage window for "writer re-elected" cases.
const TEMP_OUTAGE: Duration = Duration::from_secs(5);
/// How long to wait for every instance to be healthy before a test begins.
/// Each test crashes an instance, so a later test can start mid-recovery.
const CLUSTER_READY_TIMEOUT: Duration = Duration::from_secs(180);

// ===== Shared setup =====

/// Everything a failover test needs after the guards pass.
struct FailoverCtx {
    variant: Variant,
    driver: TestDriver,
    registry: ProxyRegistry,
    util: AuroraTestUtility,
    host_pattern: String,
    /// Whether the deployment cuts connectivity via Toxiproxy rather than a real
    /// RDS failover (RDS multi-az-cluster).
    is_maz_cluster: bool,
}

/// The driver this cell exercises. Each host cell enables exactly one driver,
/// so a cell that enabled more than one would silently run only the first.
/// `None` means no driver is enabled here.
fn failover_driver(info: &TestEnvironmentInfo) -> Option<TestDriver> {
    allowed_drivers(info).first().copied()
}

/// The liveness / instance-id query for this environment.
fn liveness_sql(info: &TestEnvironmentInfo) -> &'static str {
    instance_id_sql(info.request.engine, info.request.deployment).unwrap_or("SELECT 1")
}

/// Apply all guards and build the per-test context, or return `None` (logged) to
/// skip. Installs the `.proxied` host hook so RDS classification still works.
async fn setup(variant: Variant, info: &TestEnvironmentInfo) -> Option<FailoverCtx> {
    if require_feature(info, TestEnvironmentFeatures::FailoverSupported).skip_logged() {
        return None;
    }
    if require_feature(info, TestEnvironmentFeatures::NetworkOutagesEnabled).skip_logged() {
        return None;
    }
    if skip_for_feature(info, TestEnvironmentFeatures::Performance).skip_logged() {
        return None;
    }
    // Failover needs a writer and at least one reader; the single-instance
    // multi-az-instance deployment has neither, nor a cluster failover API.
    if require_deployment_any(
        info,
        &[
            DatabaseEngineDeployment::Aurora,
            DatabaseEngineDeployment::RdsMultiAzCluster,
        ],
    )
    .skip_logged()
    {
        return None;
    }
    // The deployment gate is not enough: a single-instance Aurora cell carries
    // FAILOVER_SUPPORTED but has no second instance to fail over to.
    let instance_count = info.database_info.instances.len();
    if instance_count < 2 {
        eprintln!("[skip] failover needs at least 2 instances, got {instance_count}");
        return None;
    }
    let Some(driver) = failover_driver(info) else {
        eprintln!("[skip] no driver enabled for this environment");
        return None;
    };
    log::info!("[{}] running under driver {driver:?}", variant.label());

    install_proxied_host_hook();
    let registry = ProxyRegistry::from_env_info(info).expect("build proxy registry");
    let host_pattern = proxied_host_pattern(info).expect("build proxied host pattern");
    let util = AuroraTestUtility::new(info)
        .await
        .expect("build AuroraTestUtility");

    // Start from a healthy cluster: each test crashes an instance, so a later
    // test can otherwise begin against a half-recovered one.
    let instance_ids: Vec<String> = info
        .database_info
        .instances
        .iter()
        .map(|i| i.instance_id.clone())
        .collect();
    util.wait_until_cluster_available().await;
    if let Err(e) = util
        .make_sure_instances_up(&instance_ids, CLUSTER_READY_TIMEOUT)
        .await
    {
        panic!("cluster was not healthy before the test started: {e}");
    }

    // Tests share one Toxiproxy daemon, so clear any blocks an earlier test
    // left behind; a half-blocked network looks like a wrapper bug.
    registry
        .enable_all_connectivity_strict()
        .await
        .expect("connectivity should be restorable before the test starts");

    Some(FailoverCtx {
        variant,
        driver,
        registry,
        util,
        host_pattern,
        is_maz_cluster: matches!(
            info.request.deployment,
            DatabaseEngineDeployment::RdsMultiAzCluster
        ),
    })
}

/// Open a connection through the given target with the failover plugin enabled.
async fn open(ctx: &FailoverCtx, target: &Target, extra: &[(&str, &str)]) -> (FoApp, FoConn) {
    let (app, result) = try_open(ctx, target, extra).await;
    let conn = result.unwrap_or_else(|e| panic!("connect through proxy: {e}"));
    (app, conn)
}

/// Like [`open`], but without TLS hostname verification. Only for the
/// RDS-Proxy-shaped alias, whose name no certificate can carry.
async fn open_without_hostname_verification(
    ctx: &FailoverCtx,
    target: &Target,
    extra: &[(&str, &str)],
) -> (FoApp, FoConn) {
    let props = merge_props(&ctx.variant.baseline_props(), extra);
    let conn_str = failover_conn_str(
        ctx.driver,
        target,
        &ctx.host_pattern,
        ctx.variant.plugins(),
        &props,
    );
    let app = FoApp::proxied_unverified_hostname(ctx.driver);
    let conn = app
        .connect(&conn_str)
        .await
        .unwrap_or_else(|e| panic!("connect through the proxy-shaped alias: {e}"));
    (app, conn)
}

/// Like [`open`], but surfaces the connect error instead of panicking. Used by
/// the connect-failover tests, where a failed connect is the expected outcome.
async fn try_open(
    ctx: &FailoverCtx,
    target: &Target,
    extra: &[(&str, &str)],
) -> (FoApp, Result<FoConn, FoError>) {
    let props = merge_props(&ctx.variant.baseline_props(), extra);
    let conn_str = failover_conn_str(
        ctx.driver,
        target,
        &ctx.host_pattern,
        ctx.variant.plugins(),
        &props,
    );
    let app = FoApp::proxied(ctx.driver);
    let result = app.connect(&conn_str).await;
    (app, result)
}

/// Assert a captured poisoned-query outcome matches the expected failover
/// outcome. `Ok(Ok(()))` means the query unexpectedly succeeded.
fn assert_outcome(
    outcome: Result<Result<(), FoError>, tokio::time::error::Elapsed>,
    expected: FailoverKind,
) {
    match outcome {
        Ok(Ok(())) => panic!("query unexpectedly succeeded; expected failover {expected:?}"),
        Ok(Err(e)) => {
            assert_eq!(classify(&e), expected, "unexpected failover outcome: {e}");
        }
        Err(_elapsed) => panic!("query timed out; expected failover {expected:?}"),
    }
}

/// Index of the instance with the given id in the (non-proxied) instance list.
fn instance_index(info: &TestEnvironmentInfo, instance_id: &str) -> usize {
    info.database_info
        .instances
        .iter()
        .position(|i| i.instance_id.eq_ignore_ascii_case(instance_id))
        .unwrap_or_else(|| panic!("instance '{instance_id}' not in database info"))
}

/// The proxied instance endpoint for `instance_id`. Failover tests connect to a
/// named instance because the cluster endpoint adds a DNS indirection: the host
/// changes even when the same node is re-elected, which makes any "did the host
/// change?" assertion meaningless.
fn instance_target(info: &TestEnvironmentInfo, instance_id: &str) -> Target {
    Target::from_proxy_instance(info, instance_index(info, instance_id))
        .expect("proxied instance target")
}

/// Resolve the current writer and open a connection to its proxied instance
/// endpoint. Returns the writer id, which every caller asserts against.
async fn open_on_writer(
    ctx: &FailoverCtx,
    info: &TestEnvironmentInfo,
    extra: &[(&str, &str)],
) -> (String, FoApp, FoConn) {
    let writer = ctx.util.writer_instance_id().await.expect("writer id");
    let target = instance_target(info, &writer);
    let (app, conn) = open(ctx, &target, extra).await;
    (writer, app, conn)
}

// ===== Writer failover =====

pub async fn writer_failover_on_query(variant: Variant) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };

    let (original_writer, _app, mut conn) = open_on_writer(&ctx, &info, &[]).await;
    let sql = liveness_sql(&info);

    conn.execute(sql).await.expect("baseline query");

    ctx.util
        .crash_instance(&ctx.registry, &original_writer)
        .await
        .expect("crash writer");

    let outcome = tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.execute(sql)).await;
    ctx.registry.enable_all_connectivity().await;
    assert_outcome(outcome, FailoverKind::Success);

    // Connected to the NEW writer: the cluster's writer per the RDS API, and
    // not the crashed one.
    let landed = conn
        .fetch_instance_id(sql)
        .await
        .expect("instance-id query on the failed-over connection");
    // On a Multi-AZ DB cluster the crash is a temporary network outage, so the
    // writer does not change and reconnecting to it is the correct outcome.
    if !ctx.is_maz_cluster {
        assert!(
            !landed.eq_ignore_ascii_case(&original_writer),
            "failover stayed on the crashed writer '{original_writer}'"
        );
    }
    assert!(
        aurora_util::verify_writer(&ctx.util, &landed).await,
        "instance '{landed}' is not the cluster writer after failover"
    );
    log::info!(
        "[{}] writer {original_writer} -> {landed}",
        ctx.variant.label()
    );

    // Queries continue to succeed on the recovered connection.
    conn.execute(sql)
        .await
        .expect("query on the new connection after failover");
}

pub async fn fail_from_reader_to_writer(variant: Variant) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };

    // Connect directly to a reader instance through its proxied endpoint.
    let reader = ctx
        .util
        .random_reader_instance_id()
        .await
        .expect("reader id");
    let target = instance_target(&info, &reader);
    let (_app, mut conn) = open(&ctx, &target, &[]).await;
    let sql = liveness_sql(&info);

    conn.execute(sql).await.expect("baseline query");

    ctx.registry
        .disable_connectivity(&reader)
        .await
        .expect("disable reader");
    let outcome = tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.execute(sql)).await;
    ctx.registry.enable_all_connectivity().await;
    assert_outcome(outcome, FailoverKind::Success);

    // Landed on a healthy instance, not the partitioned one. The mode in effect
    // is strict-writer, so that is the writer.
    let landed = conn
        .fetch_instance_id(sql)
        .await
        .expect("instance-id query on the failed-over connection");
    assert!(
        !landed.eq_ignore_ascii_case(&reader),
        "failover stayed on the partitioned instance '{reader}'"
    );
    assert!(
        aurora_util::verify_writer(&ctx.util, &landed).await,
        "strict-writer should land on the writer, got '{landed}'"
    );
    conn.execute(sql)
        .await
        .expect("query on the new connection after failover");
}

// ===== Writer failover inside a transaction =====
//
// Three cases (autocommit, explicit START TRANSACTION, commit-then-fail) reduce
// to one mechanism; the caller names the table so variants cannot be confused.
pub async fn in_transaction_failover(
    variant: Variant,
    begin_sql: &str,
    table: &str,
    commit_first: bool,
) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };

    let (writer, _app, mut conn) = open_on_writer(&ctx, &info, &[]).await;
    let sql = liveness_sql(&info);

    conn.execute(sql).await.expect("baseline query");
    conn.execute(&format!("DROP TABLE IF EXISTS {table}"))
        .await
        .expect("drop table");
    conn.execute(&format!("CREATE TABLE {table} (id INT PRIMARY KEY)"))
        .await
        .expect("create table");

    if commit_first {
        conn.execute(&format!("INSERT INTO {table} VALUES (1)"))
            .await
            .expect("seed row");
    }

    conn.execute(begin_sql).await.expect("begin transaction");
    conn.execute(&format!("INSERT INTO {table} VALUES (2)"))
        .await
        .expect("insert in transaction");

    ctx.util
        .crash_instance(&ctx.registry, &writer)
        .await
        .expect("crash writer");

    let outcome = tokio::time::timeout(
        FAILOVER_QUERY_TIMEOUT,
        conn.execute(&format!("INSERT INTO {table} VALUES (3)")),
    )
    .await;
    ctx.registry.enable_all_connectivity().await;
    assert_outcome(outcome, FailoverKind::TransactionStateUnknown);

    // The post-failover connection must not still be inside a transaction: the
    // wrapper switched connections, so the old transaction cannot carry over.
    assert!(
        !conn.is_in_transaction(),
        "connection is still marked in-transaction after failover"
    );

    // The in-transaction insert must have rolled back: only the pre-transaction
    // row (if any) should survive.
    let expected = if commit_first { 1 } else { 0 };
    let count = conn
        .fetch_i64(&format!("SELECT COUNT(*) FROM {table}"))
        .await
        .expect("count rows after failover");
    assert_eq!(count, expected, "transaction should have rolled back");

    conn.execute(&format!("DROP TABLE IF EXISTS {table}"))
        .await
        .expect("drop table cleanup");
}

/// A transaction run through the driver's guard API loses its connection to a
/// writer failover. The statement that hits the failover reports
/// `TransactionStateUnknown`, and a later `commit()` on the same guard fails
/// instead of reporting a commit that never reached the server.
pub async fn guard_commit_after_failover_fails(variant: Variant, table: &str) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };

    let (writer, _app, mut conn) = open_on_writer(&ctx, &info, &[]).await;
    conn.execute(&format!("DROP TABLE IF EXISTS {table}"))
        .await
        .expect("drop table");
    conn.execute(&format!("CREATE TABLE {table} (id INT PRIMARY KEY)"))
        .await
        .expect("create table");

    let crash = async {
        ctx.util
            .crash_instance(&ctx.registry, &writer)
            .await
            .expect("crash writer");
    };
    let (statement, commit) = conn
        .guard_transaction_across(table, FAILOVER_QUERY_TIMEOUT, crash)
        .await;
    ctx.registry.enable_all_connectivity().await;

    assert_outcome(statement, FailoverKind::TransactionStateUnknown);
    assert!(
        commit.is_err(),
        "commit after failover must not report success"
    );

    let count = conn
        .fetch_i64(&format!("SELECT COUNT(*) FROM {table}"))
        .await
        .expect("count rows after failover");
    assert_eq!(count, 0, "the transaction should have rolled back");

    conn.execute(&format!("DROP TABLE IF EXISTS {table}"))
        .await
        .expect("drop table cleanup");
}

/// A guard is dropped without commit or rollback after its connection failed
/// over mid-transaction. The drop must leave the replacement connection alone:
/// no transaction is tracked on it, the client keeps working, and none of the
/// abandoned transaction's rows were committed.
pub async fn guard_dropped_after_failover_leaves_client_usable(variant: Variant, table: &str) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };
    let sql = liveness_sql(&info);

    let (writer, _app, mut conn) = open_on_writer(&ctx, &info, &[]).await;
    conn.execute(&format!("DROP TABLE IF EXISTS {table}"))
        .await
        .expect("drop table");
    conn.execute(&format!("CREATE TABLE {table} (id INT PRIMARY KEY)"))
        .await
        .expect("create table");

    let crash = async {
        ctx.util
            .crash_instance(&ctx.registry, &writer)
            .await
            .expect("crash writer");
    };
    let statement = conn
        .guard_dropped_across(table, FAILOVER_QUERY_TIMEOUT, crash)
        .await;
    ctx.registry.enable_all_connectivity().await;

    assert_outcome(statement, FailoverKind::TransactionStateUnknown);
    assert!(
        !conn.is_in_transaction(),
        "the dropped guard left a transaction tracked on the new connection"
    );
    conn.execute(sql)
        .await
        .expect("query on the new connection after the guard was dropped");

    let count = conn
        .fetch_i64(&format!("SELECT COUNT(*) FROM {table}"))
        .await
        .expect("count rows after failover");
    assert_eq!(
        count, 0,
        "the abandoned transaction should have rolled back"
    );

    conn.execute(&format!("DROP TABLE IF EXISTS {table}"))
        .await
        .expect("drop table cleanup");
}

pub async fn writer_failover_writer_reelected(variant: Variant) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };

    let (writer, _app, mut conn) = open_on_writer(&ctx, &info, &[]).await;
    let sql = liveness_sql(&info);

    conn.execute(sql).await.expect("baseline query");

    // A bounded Toxiproxy outage so the same writer comes back and is re-elected.
    let host_before = conn.current_host();
    ctx.registry
        .simulate_temporary_failure(&writer, Duration::ZERO, TEMP_OUTAGE, ctx.is_maz_cluster)
        .await;

    let outcome = tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.execute(sql)).await;
    ctx.registry.enable_all_connectivity().await;
    assert_outcome(outcome, FailoverKind::Success);

    // The same writer was re-elected, not a different instance.
    let landed = conn
        .fetch_instance_id(sql)
        .await
        .expect("instance-id query after re-election");
    assert!(
        landed.eq_ignore_ascii_case(&writer),
        "expected re-election of writer '{writer}', but landed on '{landed}'"
    );
    assert!(
        aurora_util::verify_writer(&ctx.util, &landed).await,
        "re-elected instance '{landed}' is not the cluster writer"
    );

    // No host change. `FailoverError` carries no host, so the connection's own
    // current host is the only thing assertable here.
    let host_after = conn.current_host();
    assert_eq!(
        host_before, host_after,
        "connection host changed across a re-election of the same writer"
    );
}

// ===== Reader failover =====

pub async fn reader_failover_reader_or_writer(variant: Variant) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };

    // `enableConnectFailover` absorbs a transient connect error from the proxy
    // network while the outage is being established.
    let mut props = ctx.variant.mode_props(Mode::ReaderOrWriter);
    props.push(("enableConnectFailover", "true"));
    let (writer, _app, mut conn) = open_on_writer(&ctx, &info, &props).await;
    let sql = liveness_sql(&info);

    conn.execute(sql).await.expect("baseline query");

    ctx.registry
        .disable_connectivity(&writer)
        .await
        .expect("disable writer");
    let outcome = tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.execute(sql)).await;
    ctx.registry.enable_all_connectivity().await;
    assert_outcome(outcome, FailoverKind::Success);
}

pub async fn reader_failover_strict_reader(variant: Variant) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };

    let mut props = ctx.variant.mode_props(Mode::StrictReader);
    props.push(("failoverTimeoutMs", SLOW_FAILOVER_TIMEOUT_MS));
    let (writer, _app, mut conn) = open_on_writer(&ctx, &info, &props).await;
    let sql = liveness_sql(&info);

    conn.execute(sql).await.expect("baseline query");

    ctx.util
        .crash_instance(&ctx.registry, &writer)
        .await
        .expect("crash writer");

    let outcome = tokio::time::timeout(SLOW_FAILOVER_QUERY_TIMEOUT, conn.execute(sql)).await;
    ctx.registry.enable_all_connectivity().await;
    assert_outcome(outcome, FailoverKind::Success);

    // A reader-only mode must have landed on a reader.
    let landed = conn.fetch_instance_id(sql).await.expect("post-failover id");
    assert!(
        aurora_util::verify_reader(&ctx.util, &landed).await,
        "a reader-only mode landed on the writer '{landed}'"
    );
}

pub async fn reader_failover_writer_reelected(variant: Variant) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };

    let props = ctx.variant.mode_props(Mode::ReaderOrWriter);
    let (writer, _app, mut conn) = open_on_writer(&ctx, &info, &props).await;
    let sql = liveness_sql(&info);

    conn.execute(sql).await.expect("baseline query");

    ctx.registry
        .simulate_temporary_failure(&writer, Duration::ZERO, TEMP_OUTAGE, ctx.is_maz_cluster)
        .await;

    let outcome = tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.execute(sql)).await;
    ctx.registry.enable_all_connectivity().await;
    assert_outcome(outcome, FailoverKind::Success);
}

// ===== Failover failure =====

pub async fn failover_failed_when_all_hosts_down(variant: Variant) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };

    // Short failover timeout so the failure surfaces quickly.
    let (_writer, _app, mut conn) =
        open_on_writer(&ctx, &info, &[("failoverTimeoutMs", "1000")]).await;
    let sql = liveness_sql(&info);

    conn.execute(sql).await.expect("baseline query");

    // Cut every proxy so failover cannot find any reachable host.
    ctx.registry.disable_all_connectivity().await;
    let outcome = tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.execute(sql)).await;
    ctx.registry.enable_all_connectivity().await;
    assert_outcome(outcome, FailoverKind::Failed);

    // The connection is dead: it stays unusable even once connectivity is back,
    // so the caller must obtain a new one.
    let after_restore = tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.execute(sql)).await;
    assert!(
        !matches!(after_restore, Ok(Ok(()))),
        "connection should be dead after a failed failover, but a query succeeded"
    );
}

// ===== Connect failover =====

/// Connect failover is off by default: an unreachable target must simply fail to
/// connect, with no failover attempted. Only the default is covered here, because
/// a writer-only mode has no second host to rescue a connect to when the only
/// unreachable host is the writer itself.
pub async fn connect_failover_disabled_by_default_fails_normally(variant: Variant) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };

    let down = ctx.util.writer_instance_id().await.expect("writer id");
    let target = instance_target(&info, &down);
    ctx.registry
        .disable_connectivity(&down)
        .await
        .expect("disable target instance");

    // No enableConnectFailover property — the default (false) must apply.
    let attempt = tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, try_open(&ctx, &target, &[])).await;
    ctx.registry.enable_all_connectivity().await;

    let Ok((_app, result)) = attempt else {
        panic!("connect to a disabled proxy should be refused, but it blocked");
    };
    match result {
        Ok(_) => panic!(
            "connect succeeded against an unreachable host; connect failover \
             should be disabled by default"
        ),
        Err(e) => {
            // The error must be the raw connect failure, not a failover outcome.
            assert_eq!(
                classify(&e),
                FailoverKind::NotFailover,
                "expected a plain connect failure, got a failover outcome: {e}"
            );
        }
    }
}

// ===== Read-only error in strict-writer mode =====

/// A write rejected as read-only must trigger failover when the mode is
/// `strict-writer`, landing on the actual writer. No fault injection needed:
/// SQLSTATE 25006 on Postgres and codes 1290/1836 on MySQL classify as
/// `ErrorCategory::ReadOnly`, the same branch as a writer demoted mid-failover.
pub async fn read_only_error_in_strict_writer_mode_fails_over_to_writer(
    variant: Variant,
    table: &str,
) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };

    // Connect straight to a reader, but declare strict-writer.
    let reader = ctx
        .util
        .random_reader_instance_id()
        .await
        .expect("reader id");
    let target = instance_target(&info, &reader);
    let props = ctx.variant.mode_props(Mode::StrictWriter);
    let (_app, mut conn) = open(&ctx, &target, &props).await;
    let sql = liveness_sql(&info);

    conn.execute(sql)
        .await
        .expect("baseline query on the reader");

    // A write on a reader is rejected as read-only.
    let write_sql = format!("CREATE TABLE {table} (id INT PRIMARY KEY)");
    let outcome = tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.execute(&write_sql)).await;
    assert_outcome(outcome, FailoverKind::Success);

    // Landed on the writer.
    let landed = conn
        .fetch_instance_id(sql)
        .await
        .expect("instance-id query after read-only failover");
    assert!(
        !landed.eq_ignore_ascii_case(&reader),
        "still on the reader '{reader}' after a read-only failover"
    );
    assert!(
        aurora_util::verify_writer(&ctx.util, &landed).await,
        "strict-writer should land on the writer, got '{landed}'"
    );

    // The write now succeeds on the writer; clean up after it.
    conn.execute(&write_sql)
        .await
        .expect("write should succeed on the writer after failover");
    conn.execute(&format!("DROP TABLE IF EXISTS {table}"))
        .await
        .expect("drop probe table");
}

// ===== Failover disabled for RDS Proxy endpoints =====

/// Failover must not engage for an RDS Proxy endpoint: RDS Proxy does its own
/// failover, so the driver error must propagate unchanged. The endpoint here is
/// RDS-Proxy-*shaped* — the decision is a hostname regex (`is_rds_proxy_dns`) —
/// so this covers that branch, not RDS Proxy's own connection semantics.
pub async fn failover_disabled_for_rds_proxy_endpoint(variant: Variant) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };

    let Ok(target) = rds_proxy_shaped_target(&info) else {
        eprintln!("[skip] no RDS-Proxy-shaped alias available for this environment");
        return;
    };
    let (_app, mut conn) = open_without_hostname_verification(&ctx, &target, &[]).await;
    let sql = liveness_sql(&info);

    conn.execute(sql)
        .await
        .expect("baseline query through the RDS-Proxy-shaped endpoint");

    // The alias fronts the first instance, so cutting it cuts this endpoint.
    let first = info.database_info.instances[0].instance_id.clone();
    ctx.registry
        .disable_connectivity(&first)
        .await
        .expect("disable the instance behind the proxy-shaped alias");

    let outcome = tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.execute(sql)).await;
    ctx.registry.enable_all_connectivity().await;

    match outcome {
        Ok(Ok(())) => panic!("query unexpectedly succeeded while connectivity was down"),
        Ok(Err(e)) => {
            // The raw driver error must come through, NOT a failover outcome.
            assert_eq!(
                classify(&e),
                FailoverKind::NotFailover,
                "failover engaged for an RDS Proxy endpoint; it must be disabled: {e}"
            );
        }
        Err(_elapsed) => panic!("query blocked instead of failing against a disabled proxy"),
    }
}

// ===== Reader to reader failover =====

/// Cutting a reader in a reader-only mode must move the connection to a
/// *different reader*, not to the writer. Self-skips below two readers, since
/// there would be nowhere else to land; the `test-all-aurora-*` cells provision
/// five instances and the 3-instance multi-az-cluster cells also qualify.
pub async fn reader_failover_lands_on_a_different_reader(variant: Variant) {
    let info = super::env_info();
    let Some(ctx) = setup(variant, &info).await else {
        return;
    };

    let writer = ctx.util.writer_instance_id().await.expect("writer id");
    let readers: Vec<String> = info
        .database_info
        .instances
        .iter()
        .map(|i| i.instance_id.clone())
        .filter(|id| !id.eq_ignore_ascii_case(&writer))
        .collect();
    if readers.len() < 2 {
        eprintln!(
            "[skip] reader-to-reader failover needs 2+ readers, this cluster has {}",
            readers.len()
        );
        return;
    }

    // Connect to one reader, in a mode that must stay on readers.
    let reader = readers[0].clone();
    let target = instance_target(&info, &reader);
    let mut props = ctx.variant.mode_props(Mode::StrictReader);
    props.push(("failoverTimeoutMs", SLOW_FAILOVER_TIMEOUT_MS));
    let (_app, mut conn) = open(&ctx, &target, &props).await;
    let sql = liveness_sql(&info);

    conn.execute(sql)
        .await
        .expect("baseline query on the reader");

    ctx.registry
        .disable_connectivity(&reader)
        .await
        .expect("disable the connected reader");
    let outcome = tokio::time::timeout(SLOW_FAILOVER_QUERY_TIMEOUT, conn.execute(sql)).await;
    ctx.registry.enable_all_connectivity().await;
    assert_outcome(outcome, FailoverKind::Success);

    // Landed on a different reader — not the one cut off, and not the writer.
    let landed = conn
        .fetch_instance_id(sql)
        .await
        .expect("instance-id query after reader failover");
    assert!(
        !landed.eq_ignore_ascii_case(&reader),
        "failover stayed on the disabled reader '{reader}'"
    );
    assert!(
        aurora_util::verify_reader(&ctx.util, &landed).await,
        "a reader-only mode landed on the writer '{landed}' instead of another reader"
    );

    // The new reader connection is functional.
    conn.execute(sql)
        .await
        .expect("query on the new reader connection");
}
