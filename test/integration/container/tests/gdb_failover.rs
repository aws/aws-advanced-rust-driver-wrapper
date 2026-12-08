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

//! Region-aware failover on an Aurora global database, driven by Toxiproxy.
//!
//! The `AURORA_GLOBAL` cell gives the primary region a writer and one reader and
//! the secondary region two readers. Expectations are stated as `(region, role)`
//! and resolved against live membership by [`common::assert_landing_allowed`].
//!
//! Cutting a Toxiproxy proxy closes established connections, so a connection
//! notices within seconds; `gdb_switchover.rs` drives the same mode vocabulary
//! through a real planned switchover, which costs minutes per transition. Each
//! test sets only the one mode property that applies, never both, so a plugin
//! reading the wrong one fails rather than agreeing with a default. Connectivity
//! is restored before any assertion that can fail.

mod common;

use std::time::Duration;

use aws_rust_integration_tests::aurora_util::GlobalAuroraTestUtility;
use aws_rust_integration_tests::{
    ACTIVE_HOME_FAILOVER_MODE, DatabaseEngine, FAILOVER_HOME_REGION, FailoverKind, GdbFailoverMode,
    GdbRegion, INACTIVE_HOME_FAILOVER_MODE, Target, TestDriver, TestEnvironmentFeatures,
    TestEnvironmentInfo, allowed_drivers, gdb_conn_str, gdb_region_name,
    global_proxy_instance_host_patterns, install_proxied_host_hook, instance_id_sql,
    require_feature, require_global_database, toxiproxy::ProxyRegistry,
};

use common::{ProxiedTls, TerminalOutcome, TestApp, TestConn, TestError, classify};

/// The shared connection wrapper, bound to the **proxied** TLS connector: a
/// Toxiproxy endpoint answers to `<real-host>.proxied`, which does not match the
/// certificate the real instance presents, so hostname verification is off.
type GdbFoApp = TestApp<ProxiedTls>;
type GdbFoConn = TestConn<ProxiedTls>;
type GdbFoError = TestError;

/// The plugin chain under test. `initial_connection` is in it for
/// `wait_for_initial_topology_ms`, which only that plugin reads: without it a
/// connection can reach its first query before the host list holds the second
/// region, leaving a region-aware mode nowhere legal to land.
const PLUGINS: &str = "initial_connection,gdb_failover";

/// How long to keep using a connection while waiting for it to notice an outage.
///
/// Bounds only the "still answering normally" phase; once a call starts failing
/// over it blocks for up to `failover_timeout_ms`, which [`DRIVE_GUARD`] covers.
const DETECT_BUDGET: Duration = Duration::from_secs(60);
/// Outer guard around a whole drive-to-outcome. Must exceed [`DETECT_BUDGET`]
/// plus the `failover_timeout_ms` in effect (300s default), or the guard fires
/// first and the test reports a timeout instead of the plugin's own outcome.
/// A fast failure comes from shortening `failover_timeout_ms`, not this.
const DRIVE_GUARD: Duration = Duration::from_secs(400);
/// A short `failover_timeout_ms` for the case whose expected outcome is failure,
/// so it does not spend the default five minutes getting there.
const FAST_FAILOVER_TIMEOUT_MS: &str = "1000";
/// How long the writer stays unreachable in [`reader_mode_case`]. Bounded,
/// because failover first waits for a confirmed writer election and a Toxiproxy
/// cut elects nobody: held open, that wait never resolves and burns the whole
/// failover budget. Letting the writer back lets it finish.
const READER_MODE_OUTAGE: Duration = Duration::from_secs(20);
/// `failover_timeout_ms` for [`reader_mode_case`], replacing the 300s default.
/// Must exceed [`READER_MODE_OUTAGE`], which is dead time inside the budget,
/// and must leave [`DETECT_BUDGET`] plus itself inside [`DRIVE_GUARD`].
const READER_MODE_FAILOVER_TIMEOUT_MS: &str = "120000";
/// How long to wait for every instance in both regions to report healthy before
/// a test begins. Each test cuts connectivity, and a cross-region environment
/// takes longer to settle than a single-region one.
const CLUSTER_READY_TIMEOUT: Duration = Duration::from_secs(300);

// ===== Shared setup =====

/// Everything a GDB failover test needs once the guards pass.
struct GdbFoCtx {
    driver: TestDriver,
    engine: DatabaseEngine,
    registry: ProxyRegistry,
    util: GlobalAuroraTestUtility,
    /// The `global_cluster_instance_host_patterns` value for this environment, built
    /// from the **Toxiproxy** endpoints: one template per region, each carrying
    /// that region's proxy listen port.
    patterns: String,
    /// The instance-id query for this engine.
    sql: &'static str,
}

/// Apply the guards and build the context, or return `None` (logged) to skip.
///
/// Installs the `.proxied` host hook so the wrapper still classifies a proxied
/// hostname as RDS, and starts both regions from a healthy state.
async fn setup(info: &TestEnvironmentInfo) -> Option<GdbFoCtx> {
    if require_global_database(info).skip_logged() {
        return None;
    }
    if require_feature(info, TestEnvironmentFeatures::FailoverSupported).skip_logged() {
        return None;
    }
    if require_feature(info, TestEnvironmentFeatures::NetworkOutagesEnabled).skip_logged() {
        return None;
    }
    let Some(driver) = allowed_drivers(info).first().copied() else {
        eprintln!("[skip] no driver enabled for this environment");
        return None;
    };
    log::info!("[gdb-failover] running under driver {driver:?}");

    install_proxied_host_hook();
    let registry = ProxyRegistry::from_env_info(info).expect("build proxy registry");
    let patterns =
        global_proxy_instance_host_patterns(info).expect("build proxied global host patterns");
    log::info!("[gdb-failover] global_cluster_instance_host_patterns={patterns}");

    let util = GlobalAuroraTestUtility::new(info)
        .await
        .expect("build GlobalAuroraTestUtility");

    registry.enable_all_connectivity().await;

    // Start from a healthy database in both regions: otherwise a later test can
    // begin against a cluster still recovering and fail for an unrelated reason.
    for region in GdbRegion::ALL {
        let ids = common::region_instance_ids(info, region);
        let regional = util.region(region);
        regional.wait_until_cluster_available().await;
        if let Err(e) = regional
            .make_sure_instances_up(&ids, CLUSTER_READY_TIMEOUT)
            .await
        {
            panic!("the {region:?} region was not healthy before the test started: {e}");
        }
    }

    Some(GdbFoCtx {
        driver,
        engine: info.request.engine,
        registry,
        util,
        patterns,
        sql: instance_id_sql(info.request.engine, info.request.deployment)
            .expect("a global Aurora environment has an instance-id query"),
    })
}

/// The properties that make `home` the home region and select `mode`.
///
/// Sets exactly one of the two mode properties — active while the writer is in
/// the home region, inactive otherwise. Setting both would hide a wrong read.
fn mode_props(home_region: &str, writer_in_home: bool, mode: GdbFailoverMode) -> Vec<(&str, &str)> {
    let mode_key = if writer_in_home {
        ACTIVE_HOME_FAILOVER_MODE
    } else {
        INACTIVE_HOME_FAILOVER_MODE
    };
    vec![
        (FAILOVER_HOME_REGION, home_region),
        (mode_key, mode.as_str()),
    ]
}

/// The proxied instance endpoint for a named instance in one region.
///
/// By instance id rather than index: the two regions' instance lists are
/// independent, so an index correct for one region selects a different host.
fn proxied_target(info: &TestEnvironmentInfo, region: GdbRegion, instance_id: &str) -> Target {
    Target::from_gdb_instance(info, region, instance_id, true)
        .unwrap_or_else(|e| panic!("proxied target for '{instance_id}' in {region:?}: {e}"))
}

/// Open a connection, surfacing the error instead of panicking.
async fn try_open(
    ctx: &GdbFoCtx,
    target: &Target,
    extra: &[(&str, &str)],
) -> (GdbFoApp, Result<GdbFoConn, GdbFoError>) {
    let conn_str = gdb_conn_str(
        ctx.driver,
        target,
        ctx.engine,
        Some(&ctx.patterns),
        PLUGINS,
        extra,
    );
    let app = GdbFoApp::proxied(ctx.driver);
    let result = app.connect(&conn_str).await;
    (app, result)
}

/// Open a connection and run a baseline query, so a later failure is known to be
/// the injected outage rather than a connection that never worked.
async fn open_ready(
    ctx: &GdbFoCtx,
    target: &Target,
    extra: &[(&str, &str)],
) -> (GdbFoApp, GdbFoConn) {
    let (app, result) = try_open(ctx, target, extra).await;
    let mut conn = result.unwrap_or_else(|e| panic!("connect through {}: {e}", target.host));
    conn.fetch_instance_id(ctx.sql)
        .await
        .unwrap_or_else(|e| panic!("baseline query through {}: {e}", target.host));
    (app, conn)
}

/// Use a connection until it reports a terminal failover outcome, under an outer
/// guard so a blocked call fails this test rather than hanging the suite.
async fn drive(ctx: &GdbFoCtx, conn: &mut GdbFoConn) -> TerminalOutcome {
    match tokio::time::timeout(
        DRIVE_GUARD,
        common::drive_until_terminal(conn, ctx.sql, DETECT_BUDGET),
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(_elapsed) => {
            panic!("the connection neither failed over nor recovered within {DRIVE_GUARD:?}")
        }
    }
}

/// Unwrap a drive that was supposed to succeed, naming where it landed.
fn expect_landed(outcome: TerminalOutcome) -> String {
    match outcome {
        TerminalOutcome::Succeeded { landed: Some(id) } => id,
        TerminalOutcome::Succeeded { landed: None } => {
            panic!("failover reported success but the connection never settled on a host")
        }
        other => panic!("expected failover to succeed, got {other:?}"),
    }
}

// ===== strict_writer, home = the primary region =====
//
// The writer is where the environment was built, so the home region is active
// and `active_home_failover_mode` is the property in play.

/// Cutting the primary region's reader in `strict_writer` must move the
/// connection to that region's writer. The outage stays in place until the
/// landing is read, so the plugin cannot drift back onto the host it was cut
/// off from.
#[tokio::test]
async fn strict_writer_failover_lands_on_the_primary_writer() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    let home = gdb_region_name(&info, GdbRegion::Primary).expect("primary region name");

    let reader = ctx
        .util
        .region(GdbRegion::Primary)
        .random_reader_instance_id()
        .await
        .expect("a reader in the primary region");
    let target = proxied_target(&info, GdbRegion::Primary, &reader);
    let (_app, mut conn) = open_ready(
        &ctx,
        &target,
        &mode_props(home, true, GdbFailoverMode::StrictWriter),
    )
    .await;

    ctx.registry
        .disable_connectivity(&reader)
        .await
        .expect("disable the connected reader");
    let outcome = drive(&ctx, &mut conn).await;
    ctx.registry.enable_all_connectivity().await;

    let landed = expect_landed(outcome);
    assert!(
        !landed.eq_ignore_ascii_case(&reader),
        "failover stayed on the disabled reader '{reader}'"
    );
    common::assert_landing_allowed(
        &ctx.util,
        GdbFailoverMode::StrictWriter,
        GdbRegion::Primary,
        GdbRegion::Primary,
        &landed,
    )
    .await;
    log::info!("[gdb-failover] strict_writer: {reader} -> {landed}");

    conn.fetch_instance_id(ctx.sql)
        .await
        .expect("query on the failed-over connection");
}

/// An open transaction interrupted by failover must report that its outcome is
/// unknown, and must have rolled back. The outage is bounded: `strict_writer`
/// has one legal host here, so a writer that never returns would test a failed
/// failover instead of a lost transaction.
#[tokio::test]
async fn strict_writer_failover_in_a_transaction_reports_unknown_and_rolls_back() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    let home = gdb_region_name(&info, GdbRegion::Primary).expect("primary region name");
    let table = "gdb_fo_tx";

    let writer = ctx
        .util
        .region(GdbRegion::Primary)
        .writer_instance_id()
        .await
        .expect("the primary region's writer");
    let target = proxied_target(&info, GdbRegion::Primary, &writer);
    let (_app, mut conn) = open_ready(
        &ctx,
        &target,
        &mode_props(home, true, GdbFailoverMode::StrictWriter),
    )
    .await;

    conn.execute(&format!("DROP TABLE IF EXISTS {table}"))
        .await
        .expect("drop table");
    conn.execute(&format!("CREATE TABLE {table} (id INT PRIMARY KEY)"))
        .await
        .expect("create table");
    conn.execute("BEGIN").await.expect("begin transaction");
    conn.execute(&format!("INSERT INTO {table} VALUES (1)"))
        .await
        .expect("insert in transaction");

    // Takes the writer away and restores it on a timer, then settles, so the
    // next statement runs against a host that has already gone.
    ctx.util
        .region(GdbRegion::Primary)
        .crash_instance(&ctx.registry, &writer)
        .await
        .expect("take the writer down");

    let next = tokio::time::timeout(
        DRIVE_GUARD,
        conn.execute(&format!("INSERT INTO {table} VALUES (2)")),
    )
    .await;
    ctx.registry.enable_all_connectivity().await;

    match next {
        Ok(Ok(())) => {
            panic!("the statement succeeded; an interrupted transaction must be reported")
        }
        Err(_elapsed) => panic!("the statement never completed; expected a failover outcome"),
        Ok(Err(e)) => assert_eq!(
            classify(&e),
            FailoverKind::TransactionStateUnknown,
            "unexpected failover outcome: {e}"
        ),
    }

    // The wrapper changed connections, so the old transaction cannot carry over.
    assert!(
        !conn.in_transaction(),
        "the connection is still marked in-transaction after failover"
    );
    let count = conn
        .fetch_i64(&format!("SELECT COUNT(*) FROM {table}"))
        .await
        .expect("count rows after failover");
    assert_eq!(
        count, 0,
        "the interrupted transaction should have rolled back"
    );

    conn.execute(&format!("DROP TABLE IF EXISTS {table}"))
        .await
        .expect("drop table cleanup");
}

/// With neither region reachable, failover must report failure and leave the
/// connection dead.
///
/// Both regions, because a global database is meant to survive losing one.
#[tokio::test]
async fn failover_fails_when_neither_region_is_reachable() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    let home = gdb_region_name(&info, GdbRegion::Primary).expect("primary region name");

    let writer = ctx
        .util
        .region(GdbRegion::Primary)
        .writer_instance_id()
        .await
        .expect("the primary region's writer");
    let target = proxied_target(&info, GdbRegion::Primary, &writer);
    let mut props = mode_props(home, true, GdbFailoverMode::StrictWriter);
    props.push(("failover_timeout_ms", FAST_FAILOVER_TIMEOUT_MS));
    let (_app, mut conn) = open_ready(&ctx, &target, &props).await;

    ctx.registry.disable_all_connectivity().await;
    let outcome = drive(&ctx, &mut conn).await;
    ctx.registry.enable_all_connectivity().await;

    assert!(
        matches!(outcome, TerminalOutcome::Failed { .. }),
        "expected failover to report failure, got {outcome:?}"
    );

    // Dead for good: a failed failover left nothing to fall back to, so the
    // caller has to obtain a new connection even once connectivity is back.
    let after_restore = tokio::time::timeout(DRIVE_GUARD, conn.fetch_instance_id(ctx.sql)).await;
    assert!(
        !matches!(after_restore, Ok(Ok(_))),
        "a query succeeded after a failed failover; the connection should be dead"
    );
}

/// Several connections sharing an outage must each report failover
/// independently, and each land somewhere the mode permits. The plugin keys
/// topology state by cluster id and each connection here has its own, so one
/// connection's failover cannot stand in for another's.
#[tokio::test]
async fn concurrent_connections_each_report_failover() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    let home = gdb_region_name(&info, GdbRegion::Primary).expect("primary region name");

    let reader = ctx
        .util
        .region(GdbRegion::Primary)
        .random_reader_instance_id()
        .await
        .expect("a reader in the primary region");
    let target = proxied_target(&info, GdbRegion::Primary, &reader);
    let props = mode_props(home, true, GdbFailoverMode::StrictWriter);

    let (_app_a, mut conn_a) = open_ready(&ctx, &target, &props).await;
    let (_app_b, mut conn_b) = open_ready(&ctx, &target, &props).await;
    let (_app_c, mut conn_c) = open_ready(&ctx, &target, &props).await;

    ctx.registry
        .disable_connectivity(&reader)
        .await
        .expect("disable the connected reader");
    // Concurrently rather than spawned: the outage is shared, so they must be in
    // flight together for this to differ from running them one at a time.
    let (a, b, c) = tokio::join!(
        drive(&ctx, &mut conn_a),
        drive(&ctx, &mut conn_b),
        drive(&ctx, &mut conn_c),
    );
    ctx.registry.enable_all_connectivity().await;

    for (label, outcome) in [("a", a), ("b", b), ("c", c)] {
        let landed = match outcome {
            TerminalOutcome::Succeeded { landed: Some(id) } => id,
            other => panic!("connection {label} did not fail over cleanly: {other:?}"),
        };
        common::assert_landing_allowed(
            &ctx.util,
            GdbFailoverMode::StrictWriter,
            GdbRegion::Primary,
            GdbRegion::Primary,
            &landed,
        )
        .await;
    }
}

/// A write rejected as read-only must trigger failover in `strict_writer`,
/// landing the connection on the writer. No fault injection needed: the error
/// is deterministic and already classified — SQLSTATE 25006 on Postgres, error
/// codes 1290/1836 on MySQL.
#[tokio::test]
async fn a_read_only_error_fails_over_to_the_primary_writer() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    let home = gdb_region_name(&info, GdbRegion::Primary).expect("primary region name");

    let reader = ctx
        .util
        .region(GdbRegion::Primary)
        .random_reader_instance_id()
        .await
        .expect("a reader in the primary region");
    let target = proxied_target(&info, GdbRegion::Primary, &reader);
    let (_app, mut conn) = open_ready(
        &ctx,
        &target,
        &mode_props(home, true, GdbFailoverMode::StrictWriter),
    )
    .await;

    let table = "gdb_fo_read_only_probe";
    let write_sql = format!("CREATE TABLE {table} (id INT PRIMARY KEY)");
    let outcome = tokio::time::timeout(DRIVE_GUARD, conn.execute(&write_sql)).await;
    match outcome {
        Ok(Ok(())) => panic!("the write succeeded on a reader; it should have been rejected"),
        Err(_elapsed) => panic!("the write never completed; expected a failover outcome"),
        Ok(Err(e)) => assert_eq!(
            classify(&e),
            FailoverKind::Success,
            "a read-only error in strict_writer must trigger failover: {e}"
        ),
    }

    let landed = conn
        .fetch_instance_id(ctx.sql)
        .await
        .expect("instance-id query after a read-only failover");
    assert!(
        !landed.eq_ignore_ascii_case(&reader),
        "still on the reader '{reader}' after a read-only failover"
    );
    common::assert_landing_allowed(
        &ctx.util,
        GdbFailoverMode::StrictWriter,
        GdbRegion::Primary,
        GdbRegion::Primary,
        &landed,
    )
    .await;

    conn.execute(&write_sql)
        .await
        .expect("the write should succeed on the writer after failover");
    conn.execute(&format!("DROP TABLE IF EXISTS {table}"))
        .await
        .expect("drop probe table");
}

// ===== Every reader-admitting mode, home = the primary region =====
//
// One case per mode, sharing a body. Every host but the writer stays reachable,
// which is what distinguishes `strict_home_reader` from the out-of-home mode.

/// Break the connection from the primary writer and assert the landing is one
/// the mode permits.
async fn reader_mode_case(mode: GdbFailoverMode) {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    let home = gdb_region_name(&info, GdbRegion::Primary).expect("primary region name");

    let writer = ctx
        .util
        .region(GdbRegion::Primary)
        .writer_instance_id()
        .await
        .expect("the primary region's writer");
    let target = proxied_target(&info, GdbRegion::Primary, &writer);
    let mut props = mode_props(home, true, mode);
    props.push(("failover_timeout_ms", READER_MODE_FAILOVER_TIMEOUT_MS));
    let (_app, mut conn) = open_ready(&ctx, &target, &props).await;

    ctx.registry
        .simulate_temporary_failure(&writer, Duration::ZERO, READER_MODE_OUTAGE, false)
        .await;
    let outcome = drive(&ctx, &mut conn).await;
    ctx.registry.enable_all_connectivity().await;

    // The writer is reachable again by now, so the writer-admitting modes may
    // legitimately settle back on it; "not the writer" would be wrong for them.
    let landed = expect_landed(outcome);
    common::assert_landing_allowed(
        &ctx.util,
        mode,
        GdbRegion::Primary,
        GdbRegion::Primary,
        &landed,
    )
    .await;
    log::info!("[gdb-failover] {}: {writer} -> {landed}", mode.as_str());

    conn.fetch_instance_id(ctx.sql)
        .await
        .expect("query on the failed-over connection");
}

#[tokio::test]
async fn strict_home_reader_stays_in_the_home_region() {
    reader_mode_case(GdbFailoverMode::StrictHomeReader).await;
}

#[tokio::test]
async fn strict_out_of_home_reader_leaves_the_home_region() {
    reader_mode_case(GdbFailoverMode::StrictOutOfHomeReader).await;
}

#[tokio::test]
async fn strict_any_reader_accepts_a_reader_in_either_region() {
    reader_mode_case(GdbFailoverMode::StrictAnyReader).await;
}

#[tokio::test]
async fn home_reader_or_writer_stays_in_the_home_region() {
    reader_mode_case(GdbFailoverMode::HomeReaderOrWriter).await;
}

#[tokio::test]
async fn out_of_home_reader_or_writer_takes_an_out_of_home_reader() {
    reader_mode_case(GdbFailoverMode::OutOfHomeReaderOrWriter).await;
}

#[tokio::test]
async fn any_reader_or_writer_accepts_any_host() {
    reader_mode_case(GdbFailoverMode::AnyReaderOrWriter).await;
}

// ===== Home = the secondary region =====
//
// The writer is not in its home region, so `inactive_home_failover_mode` is the
// property in play and the two "home" modes mean the opposite of above.

/// `strict_home_reader` with the secondary region as home must stay inside that
/// region. Cutting one of its two readers leaves exactly one legal host; the
/// primary region's reader stays reachable and would satisfy a region-blind
/// implementation.
#[tokio::test]
async fn strict_home_reader_stays_inside_the_secondary_region() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    let home = gdb_region_name(&info, GdbRegion::Secondary).expect("secondary region name");

    let secondary = common::region_instance_ids(&info, GdbRegion::Secondary);
    if secondary.len() < 2 {
        eprintln!(
            "[skip] staying inside the home region needs 2+ secondary readers, this environment \
             published {}",
            secondary.len()
        );
        return;
    }
    let connected = secondary[0].clone();
    let target = proxied_target(&info, GdbRegion::Secondary, &connected);
    let (_app, mut conn) = open_ready(
        &ctx,
        &target,
        &mode_props(home, false, GdbFailoverMode::StrictHomeReader),
    )
    .await;

    ctx.registry
        .disable_connectivity(&connected)
        .await
        .expect("disable the connected secondary reader");
    let outcome = drive(&ctx, &mut conn).await;
    ctx.registry.enable_all_connectivity().await;

    let landed = expect_landed(outcome);
    assert!(
        !landed.eq_ignore_ascii_case(&connected),
        "failover stayed on the disabled reader '{connected}'"
    );
    common::assert_landing_allowed(
        &ctx.util,
        GdbFailoverMode::StrictHomeReader,
        GdbRegion::Secondary,
        GdbRegion::Primary,
        &landed,
    )
    .await;
}

/// `strict_out_of_home_reader` with the secondary region as home must cross into
/// the primary region, and must pick a reader there rather than the writer.
#[tokio::test]
async fn strict_out_of_home_reader_leaves_the_secondary_region() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    let home = gdb_region_name(&info, GdbRegion::Secondary).expect("secondary region name");

    let connected = common::region_instance_ids(&info, GdbRegion::Secondary)
        .first()
        .cloned()
        .expect("a reader in the secondary region");
    let target = proxied_target(&info, GdbRegion::Secondary, &connected);
    let (_app, mut conn) = open_ready(
        &ctx,
        &target,
        &mode_props(home, false, GdbFailoverMode::StrictOutOfHomeReader),
    )
    .await;

    ctx.registry
        .disable_connectivity(&connected)
        .await
        .expect("disable the connected secondary reader");
    let outcome = drive(&ctx, &mut conn).await;
    ctx.registry.enable_all_connectivity().await;

    let landed = expect_landed(outcome);
    common::assert_landing_allowed(
        &ctx.util,
        GdbFailoverMode::StrictOutOfHomeReader,
        GdbRegion::Secondary,
        GdbRegion::Primary,
        &landed,
    )
    .await;
}

/// A region restriction that excludes everywhere the mode permits must not let
/// failover place the connection. The outcome is asserted as "not success"
/// rather than as a specific error, because failing the failover and giving up
/// are both defensible; landing on an excluded host is not.
#[tokio::test]
async fn accessible_regions_limited_to_home_refuses_an_out_of_home_reader() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    let home = gdb_region_name(&info, GdbRegion::Secondary).expect("secondary region name");

    let connected = common::region_instance_ids(&info, GdbRegion::Secondary)
        .first()
        .cloned()
        .expect("a reader in the secondary region");
    let target = proxied_target(&info, GdbRegion::Secondary, &connected);
    let mut props = mode_props(home, false, GdbFailoverMode::StrictOutOfHomeReader);
    props.push(("gdb_accessible_regions", home));
    props.push(("failover_timeout_ms", FAST_FAILOVER_TIMEOUT_MS));

    // The restriction constrains only where failover may land, so connect is
    // expected to succeed and a failure here is an environment problem.
    let (_app, mut conn) = open_ready(&ctx, &target, &props).await;

    ctx.registry
        .disable_connectivity(&connected)
        .await
        .expect("disable the connected secondary reader");
    let outcome = drive(&ctx, &mut conn).await;
    ctx.registry.enable_all_connectivity().await;

    if let TerminalOutcome::Succeeded { landed } = &outcome {
        panic!(
            "failover succeeded onto {landed:?} while restricted to {home}, which holds no host \
             strict_out_of_home_reader permits"
        );
    }
    log::info!("[gdb-failover] refused as expected: {outcome:?}");
}
