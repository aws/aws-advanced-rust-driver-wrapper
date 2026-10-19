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

//! Failover plugin integration tests.
//!
//! The failover plugin is not implemented yet, so every test here is gated behind
//! [`failover_plugin_ready`] (env `TEST_FAILOVER_PLUGIN_READY=true`) in addition
//! to `FAILOVER_SUPPORTED` + `NETWORK_OUTAGES_ENABLED`. Until the plugin lands
//! they self-skip; set the env var to run them.
//!
//! ## Drivers
//! All three wrapper drivers run here; each host cell enables exactly one, and
//! [`failover_driver`] picks it up, so the same test bodies run under whichever
//! was provisioned.
//!
//! Connections go through a Toxiproxy endpoint whose `.proxied` hostname does not
//! match the RDS certificate, so hostname verification has to be off on every
//! path: sqlx's `sslmode=require` encrypts without verifying, and the tokio path
//! uses [`proxied_tls_connector`] (native-tls with hostname checking disabled)
//! in place of its usual verifying rustls config.
//!
//! The drivers report failover differently — tokio-postgres returns the typed
//! `PluginError`, while the sqlx crates must return `sqlx::Error` — so
//! [`classify`] dispatches to [`classify_plugin_error`] or
//! [`classify_sqlx_error`] and the test bodies assert on the same
//! [`FailoverKind`] either way.
//!
//! ## Two gates
//! [`failover_plugin_ready`] covers the suite. The four tests that drive a mode
//! other than `strict-writer` sit behind [`failover_reader_ready`] as well,
//! because reader failover is a later milestone than writer failover and its
//! code path currently reconnects to nothing.
//!
//! ## Failure injection
//! - Aurora: `crash_instance` triggers a real RDS failover.
//! - RDS multi-az-cluster: `crash_instance` cuts connectivity via Toxiproxy.
//! - "writer re-elected" cases always use a bounded Toxiproxy outage so the same
//!   writer returns, regardless of deployment.
//!
//! Toxiproxy outages disable the proxy, which closes established connections, so
//! the driver reports a failed read promptly and failover has something to react
//! to. These tests therefore assert on the failover outcome, never on a timeout.
//! Connections are opened to a named instance endpoint rather than the cluster
//! endpoint, so the host the wrapper reports is a concrete node throughout.
//!
//! ## Cleanup
//! Connectivity is restored before any failure assertion, so a failed assertion
//! never leaves a proxy poisoned for a later test.

mod common;

use std::time::Duration;

use aws_rust_integration_tests::aurora_util::{self, AuroraTestUtility};
use aws_rust_integration_tests::{
    DatabaseEngineDeployment, FailoverKind, Target, TestDriver, TestEnvironmentFeatures,
    TestEnvironmentInfo, allowed_drivers, classify_plugin_error, classify_sqlx_error,
    failover_conn_str, failover_plugin_ready, failover_reader_ready, install_proxied_host_hook,
    instance_id_sql, proxied_host_pattern, proxied_tls_connector, rds_proxy_shaped_target,
    require_deployment_any, require_feature, toxiproxy::ProxyRegistry,
};
use aws_sqlx_mysql::{App as MysqlApp, AwsMySqlConnection, SqlxMySqlDriverDialect};
use aws_sqlx_postgres::{App as PgApp, AwsPgConnection, SqlxPgDriverDialect};
use aws_tokio_postgres::{
    App as TokioApp, AwsClient, AwsGenericClient, PluginError, TokioDriverDialect,
};

/// TLS type used on the proxied tokio path (hostname verification disabled).
type ProxiedTls = postgres_native_tls::MakeTlsConnector;

/// Outer guard for a failover query, for the default `failoverTimeoutMs`.
///
/// It must EXCEED the `failoverTimeoutMs` in effect (300s is the plugin
/// default), or the guard fires first and the test reports a timeout instead of
/// the plugin's own outcome — masking the thing under test. Tests that want a
/// fast failure shorten `failoverTimeoutMs` rather than this.
const FAILOVER_QUERY_TIMEOUT: Duration = Duration::from_secs(310);
/// A raised `failoverTimeoutMs` for the cases that need Aurora extra time to
/// produce a reachable reader, with [`SLOW_FAILOVER_QUERY_TIMEOUT`] as the
/// matching guard. The two are defined together so they cannot drift apart.
const SLOW_FAILOVER_TIMEOUT_MS: &str = "600000";
/// Outer guard for the tests that set [`SLOW_FAILOVER_TIMEOUT_MS`].
const SLOW_FAILOVER_QUERY_TIMEOUT: Duration = Duration::from_secs(610);
/// Bounded outage window for "writer re-elected" cases.
const TEMP_OUTAGE: Duration = Duration::from_secs(5);
/// How long to wait for every instance to be healthy before a test begins.
/// Each test crashes an instance, so without this budget a later test can start
/// against a cluster that is still recovering.
const CLUSTER_READY_TIMEOUT: Duration = Duration::from_secs(180);

// ===== Driver-agnostic connection wrapper =====

/// Error from a failover-test operation. The drivers surface failover
/// differently — tokio-postgres returns the wrapper's typed `PluginError`, while
/// the sqlx boundary flattens it into `sqlx::Error::Protocol` — so both are kept
/// and classified by their respective classifier.
enum FoError {
    Sqlx(sqlx::Error),
    Plugin(PluginError),
}

impl std::fmt::Display for FoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FoError::Sqlx(e) => write!(f, "{e}"),
            FoError::Plugin(e) => write!(f, "{e}"),
        }
    }
}

/// Renders via `Display` so `.expect()` panics carry the readable driver message
/// rather than the derived struct dump.
impl std::fmt::Debug for FoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

/// Classify a failover outcome regardless of which driver produced the error.
fn classify(err: &FoError) -> FailoverKind {
    match err {
        FoError::Sqlx(e) => classify_sqlx_error(e),
        FoError::Plugin(e) => classify_plugin_error(e),
    }
}

/// Shared wrapper services, one per driver. Kept alive alongside the connection
/// (the connection clones Arc service handles rather than borrowing the `App`).
enum FoApp {
    SqlxPg(PgApp<SqlxPgDriverDialect>),
    SqlxMysql(MysqlApp<SqlxMySqlDriverDialect>),
    TokioPg(TokioApp<TokioDriverDialect<ProxiedTls>>, ProxiedTls),
}

/// An open failover-test connection.
enum FoConn {
    SqlxPg(AwsPgConnection),
    SqlxMysql(AwsMySqlConnection),
    TokioPg(AwsClient<ProxiedTls>),
}

impl FoApp {
    fn new(driver: TestDriver) -> Self {
        match driver {
            TestDriver::SqlxPostgres => FoApp::SqlxPg(PgApp::new()),
            TestDriver::SqlxMysql => FoApp::SqlxMysql(MysqlApp::new()),
            TestDriver::TokioPostgres => FoApp::TokioPg(
                TokioApp::new(),
                proxied_tls_connector().expect("build proxied TLS connector"),
            ),
        }
    }

    async fn connect(&self, conn_str: &str) -> Result<FoConn, FoError> {
        match self {
            FoApp::SqlxPg(app) => AwsPgConnection::connect(app, conn_str)
                .await
                .map(FoConn::SqlxPg)
                .map_err(FoError::Sqlx),
            FoApp::SqlxMysql(app) => AwsMySqlConnection::connect(app, conn_str)
                .await
                .map(FoConn::SqlxMysql)
                .map_err(FoError::Sqlx),
            FoApp::TokioPg(app, tls) => aws_tokio_postgres::connect(app, conn_str, tls.clone())
                .await
                .map(FoConn::TokioPg)
                .map_err(FoError::Plugin),
        }
    }
}

impl FoConn {
    /// Execute a statement, discarding any rows. Used for both liveness probes
    /// and transaction-control statements.
    async fn execute(&mut self, sql: &str) -> Result<(), FoError> {
        match self {
            FoConn::SqlxPg(c) => sqlx::query(sql)
                .execute(c)
                .await
                .map(|_| ())
                .map_err(FoError::Sqlx),
            // MySQL rejects BEGIN / START TRANSACTION over the prepared-statement
            // protocol (error 1295). `raw_sql` uses the text protocol, which
            // accepts transaction-control statements, and still funnels through
            // the wrapper's Executor so failover interception is preserved.
            FoConn::SqlxMysql(c) => sqlx::raw_sql(sql)
                .execute(c)
                .await
                .map(|_| ())
                .map_err(FoError::Sqlx),
            FoConn::TokioPg(c) => c
                .execute(sql, &[])
                .await
                .map(|_| ())
                .map_err(FoError::Plugin),
        }
    }

    /// Fetch a single string column (used for the instance-id query).
    async fn fetch_instance_id(&mut self, sql: &str) -> Result<String, FoError> {
        use sqlx::Row;
        match self {
            FoConn::SqlxPg(c) => sqlx::query(sql)
                .fetch_one(c)
                .await
                .and_then(|r| r.try_get::<String, _>(0))
                .map_err(FoError::Sqlx),
            FoConn::SqlxMysql(c) => sqlx::query(sql)
                .fetch_one(c)
                .await
                .and_then(|r| r.try_get::<String, _>(0))
                .map_err(FoError::Sqlx),
            FoConn::TokioPg(c) => c
                .query_one(sql, &[])
                .await
                .map(|r| r.get::<_, String>(0))
                .map_err(FoError::Plugin),
        }
    }

    /// Whether the wrapper considers this connection inside a transaction.
    fn is_in_transaction(&self) -> bool {
        match self {
            FoConn::SqlxPg(c) => c.container().plugin_service().is_in_transaction(),
            FoConn::SqlxMysql(c) => c.container().plugin_service().is_in_transaction(),
            FoConn::TokioPg(c) => c.container().plugin_service().is_in_transaction(),
        }
    }

    /// The host the wrapper currently considers this connection attached to.
    fn current_host(&self) -> Option<String> {
        let spec = match self {
            FoConn::SqlxPg(c) => c.container().plugin_service().current_host(),
            FoConn::SqlxMysql(c) => c.container().plugin_service().current_host(),
            FoConn::TokioPg(c) => c.container().plugin_service().current_host(),
        };
        spec.map(|h| h.host)
    }

    /// Fetch a single integer column (used for the rollback row-count check).
    async fn fetch_i64(&mut self, sql: &str) -> Result<i64, FoError> {
        use sqlx::Row;
        match self {
            FoConn::SqlxPg(c) => sqlx::query(sql)
                .fetch_one(c)
                .await
                .and_then(|r| r.try_get::<i64, _>(0))
                .map_err(FoError::Sqlx),
            FoConn::SqlxMysql(c) => sqlx::query(sql)
                .fetch_one(c)
                .await
                .and_then(|r| r.try_get::<i64, _>(0))
                .map_err(FoError::Sqlx),
            FoConn::TokioPg(c) => c
                .query_one(sql, &[])
                .await
                .map(|r| r.get::<_, i64>(0))
                .map_err(FoError::Plugin),
        }
    }
}

// ===== Shared setup =====

/// Everything a failover test needs after the guards pass.
struct FailoverCtx {
    driver: TestDriver,
    registry: ProxyRegistry,
    util: AuroraTestUtility,
    host_pattern: String,
    /// Whether the deployment cuts connectivity via Toxiproxy rather than a real
    /// RDS failover (RDS multi-az-cluster).
    is_maz_cluster: bool,
}

/// The driver this cell exercises. Each host cell enables exactly one driver
/// (the rest carry `SKIP_*_DRIVER_TESTS`), so the same test bodies run under
/// whichever driver was provisioned. `None` means no driver is enabled here.
fn failover_driver(info: &TestEnvironmentInfo) -> Option<TestDriver> {
    allowed_drivers(info).first().copied()
}

/// The liveness / instance-id query for this environment.
fn liveness_sql(info: &TestEnvironmentInfo) -> &'static str {
    instance_id_sql(info.request.engine, info.request.deployment).unwrap_or("SELECT 1")
}

/// Apply all guards and build the per-test context, or return `None` (logged) to
/// skip. Installs the `.proxied` host hook so RDS classification still works.
async fn setup(info: &TestEnvironmentInfo) -> Option<FailoverCtx> {
    if require_feature(info, TestEnvironmentFeatures::FailoverSupported).skip_logged() {
        return None;
    }
    if require_feature(info, TestEnvironmentFeatures::NetworkOutagesEnabled).skip_logged() {
        return None;
    }
    // Failover needs a cluster with a writer and at least one reader. The
    // single-instance multi-az-instance deployment has neither a reader nor a
    // cluster failover API, so it is excluded.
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
    if failover_plugin_ready().skip_logged() {
        return None;
    }
    // The deployment gate above is not enough: the Aurora tasks also provision a
    // single-instance cell, which carries FAILOVER_SUPPORTED but has no second
    // instance to fail over to.
    let instance_count = info.database_info.instances.len();
    if instance_count < 2 {
        eprintln!("[skip] failover needs at least 2 instances, got {instance_count}");
        return None;
    }
    let Some(driver) = failover_driver(info) else {
        eprintln!("[skip] no driver enabled for this environment");
        return None;
    };
    log::info!("[failover] running under driver {driver:?}");

    install_proxied_host_hook();
    let registry = ProxyRegistry::from_env_info(info).expect("build proxy registry");
    let host_pattern = proxied_host_pattern(info).expect("build proxied host pattern");
    let util = AuroraTestUtility::new(info)
        .await
        .expect("build AuroraTestUtility");

    // Start from a healthy cluster. Each test crashes an instance, so without this
    // a later test can begin against a half-recovered cluster and fail for reasons
    // unrelated to what it is asserting.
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
    Some(FailoverCtx {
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

/// [`setup`] plus the reader-failover gate, for the tests that drive a mode
/// other than `strict-writer`. Reader failover lands separately from writer
/// failover, so those tests stay off until it exists.
async fn reader_setup(info: &TestEnvironmentInfo) -> Option<FailoverCtx> {
    if failover_reader_ready().skip_logged() {
        return None;
    }
    setup(info).await
}

/// Open a connection through the given target with the failover plugin enabled.
async fn open(ctx: &FailoverCtx, target: &Target, extra: &[(&str, &str)]) -> (FoApp, FoConn) {
    let (app, result) = try_open(ctx, target, extra).await;
    let conn = result.unwrap_or_else(|e| panic!("connect through proxy: {e}"));
    (app, conn)
}

/// Like [`open`], but surfaces the connect error instead of panicking. Used by
/// the connect-failover tests, where a failed connect is the expected outcome.
async fn try_open(
    ctx: &FailoverCtx,
    target: &Target,
    extra: &[(&str, &str)],
) -> (FoApp, Result<FoConn, FoError>) {
    let conn_str = failover_conn_str(ctx.driver, target, &ctx.host_pattern, extra);
    let app = FoApp::new(ctx.driver);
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

/// The proxied instance endpoint for `instance_id`.
///
/// Failover tests connect to a named instance rather than the cluster endpoint.
/// The cluster endpoint adds a DNS indirection:
/// the wrapper starts out attached to the endpoint hostname and moves to a
/// concrete instance host during failover, so the host changes even when the
/// same node is re-elected — which makes any "did the host change?" assertion
/// meaningless.
fn instance_target(info: &TestEnvironmentInfo, instance_id: &str) -> Target {
    Target::from_proxy_instance(info, instance_index(info, instance_id))
        .expect("proxied instance target")
}

/// Resolve the current writer and open a connection to its proxied instance
/// endpoint. Returns the writer id alongside the connection, since every caller
/// needs it to assert where failover landed.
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

#[tokio::test]
async fn writer_failover_on_query() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    ctx.registry.enable_all_connectivity().await;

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

    // Connected to the NEW writer: the instance the connection landed on must be
    // the cluster's writer per the RDS API, and must not be the crashed one.
    let landed = conn
        .fetch_instance_id(sql)
        .await
        .expect("instance-id query on the failed-over connection");
    assert!(
        !landed.eq_ignore_ascii_case(&original_writer),
        "failover stayed on the crashed writer '{original_writer}'"
    );
    assert!(
        aurora_util::verify_writer(&ctx.util, &landed).await,
        "instance '{landed}' is not the cluster writer after failover"
    );
    log::info!("[failover] writer {original_writer} -> {landed}");

    // Queries continue to succeed on the recovered connection.
    conn.execute(sql)
        .await
        .expect("query on the new connection after failover");
}

#[tokio::test]
async fn fail_from_reader_to_writer() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    ctx.registry.enable_all_connectivity().await;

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

    // Landed on a healthy instance that is not the partitioned one, and the
    // connection is functional there. Default mode is strict-writer, so this is
    // the writer.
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
        "strict-writer default should land on the writer, got '{landed}'"
    );
    conn.execute(sql)
        .await
        .expect("query on the new connection after failover");
}

// ===== Writer failover inside a transaction =====
//
// Three cases: an autocommit transaction, an explicit START TRANSACTION, and a
// commit-then-fail sequence. The sqlx drivers have no autocommit API, so all
// three reduce to the same mechanism (open a transaction, crash, next statement
// is TransactionStateUnknown). They stay as separate named tests so a
// regression in any one of the three is named in the output; the shared logic
// lives in `in_transaction_failover`.

async fn in_transaction_failover(begin_sql: &str, table: &str, commit_first: bool) {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    ctx.registry.enable_all_connectivity().await;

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

#[tokio::test]
async fn writer_fail_in_transaction_set_autocommit_false() {
    in_transaction_failover("BEGIN", "fo_tx_autocommit", false).await;
}

#[tokio::test]
async fn writer_fail_in_transaction_start_transaction() {
    in_transaction_failover("START TRANSACTION", "fo_tx_start", false).await;
}

#[tokio::test]
async fn fail_from_writer_in_transaction() {
    in_transaction_failover("BEGIN", "fo_tx_fail_from_writer", true).await;
}

#[tokio::test]
async fn writer_failover_writer_reelected() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    ctx.registry.enable_all_connectivity().await;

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

    // The same writer was re-elected: the connection is back on the instance
    // that blipped, not on a different one.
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

    // No host change: the wrapper is attached to the same host it started on.
    // `FailoverError` carries no host, so the connection's own current host is
    // the only thing that can be asserted here.
    let host_after = conn.current_host();
    assert_eq!(
        host_before, host_after,
        "connection host changed across a re-election of the same writer"
    );
}

// ===== Reader failover =====

#[tokio::test]
async fn reader_failover_reader_or_writer() {
    let info = common::env_info();
    let Some(ctx) = reader_setup(&info).await else {
        return;
    };
    ctx.registry.enable_all_connectivity().await;

    let (writer, _app, mut conn) = open_on_writer(
        &ctx,
        &info,
        &[
            ("failoverMode", "reader-or-writer"),
            ("enableConnectFailover", "true"),
        ],
    )
    .await;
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

#[tokio::test]
async fn reader_failover_strict_reader() {
    let info = common::env_info();
    let Some(ctx) = reader_setup(&info).await else {
        return;
    };
    ctx.registry.enable_all_connectivity().await;

    let (writer, _app, mut conn) = open_on_writer(
        &ctx,
        &info,
        &[
            ("failoverMode", "strict-reader"),
            ("failoverTimeoutMs", SLOW_FAILOVER_TIMEOUT_MS),
        ],
    )
    .await;
    let sql = liveness_sql(&info);

    conn.execute(sql).await.expect("baseline query");

    ctx.util
        .crash_instance(&ctx.registry, &writer)
        .await
        .expect("crash writer");

    let outcome = tokio::time::timeout(SLOW_FAILOVER_QUERY_TIMEOUT, conn.execute(sql)).await;
    ctx.registry.enable_all_connectivity().await;
    assert_outcome(outcome, FailoverKind::Success);

    // Strict-reader must have landed on a reader.
    let landed = conn.fetch_instance_id(sql).await.expect("post-failover id");
    assert!(
        aurora_util::verify_reader(&ctx.util, &landed).await,
        "strict-reader landed on the writer '{landed}'"
    );
}

#[tokio::test]
async fn reader_failover_writer_reelected() {
    let info = common::env_info();
    let Some(ctx) = reader_setup(&info).await else {
        return;
    };
    ctx.registry.enable_all_connectivity().await;

    let (writer, _app, mut conn) =
        open_on_writer(&ctx, &info, &[("failoverMode", "reader-or-writer")]).await;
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

#[tokio::test]
async fn failover_failed_when_all_hosts_down() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    ctx.registry.enable_all_connectivity().await;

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
    // because a failed failover leaves nothing to fall back to. The caller must
    // obtain a new connection.
    let after_restore = tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.execute(sql)).await;
    assert!(
        !matches!(after_restore, Ok(Ok(()))),
        "connection should be dead after a failed failover, but a query succeeded"
    );
}

// ===== Connect failover =====
//
// These two tests are a pair: the same unreachable target, differing only in
// `enableConnectFailover`. Together they pin both halves of the behavior —
// opt-in rescues the connect, and the default does not.

/// With `enableConnectFailover=true`, connecting to an unreachable host must
/// still produce a usable connection, on a different host.
///
/// Ignored: this cold-start scenario cannot pass as written. The target is a
/// single instance endpoint that is cut before the first connect, so no
/// connection ever succeeds and the wrapper never discovers cluster topology —
/// leaving failover with no other host to try. Connect failover needs a
/// reachable bootstrap host (normally the cluster endpoint, whose DNS re-points
/// to a live instance) or a cached topology; the Toxiproxy harness cannot
/// simulate that DNS re-pointing (a disabled proxy is simply dead). The JDBC
/// reference has the same cold-start limitation and no equivalent test. Revisit
/// if the topology monitor gains cluster-endpoint bootstrap on cold start.
#[ignore = "cold-start connect failover needs reachable topology bootstrap; not supported and not simulable under Toxiproxy"]
#[tokio::test]
async fn connect_failover_enabled_connects_to_another_host() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    ctx.registry.enable_all_connectivity().await;

    // Target one instance and cut it off BEFORE connecting, so the initial
    // connect attempt is the thing that fails.
    let down = ctx.util.writer_instance_id().await.expect("writer id");
    let target = instance_target(&info, &down);
    ctx.registry
        .disable_connectivity(&down)
        .await
        .expect("disable target instance");

    // Timeout-wrapped like the disabled-by-default counterpart, as a guard: an
    // un-bounded connect that blocks would hang the whole suite rather than
    // failing this test.
    let attempt = tokio::time::timeout(
        FAILOVER_QUERY_TIMEOUT,
        try_open(&ctx, &target, &[("enableConnectFailover", "true")]),
    )
    .await;
    ctx.registry.enable_all_connectivity().await;

    let Ok((_app, result)) = attempt else {
        panic!("connect failover did not resolve within {FAILOVER_QUERY_TIMEOUT:?}");
    };
    let mut conn = match result {
        Ok(conn) => conn,
        Err(e) => panic!("connect failover should have rescued the connect, but it failed: {e}"),
    };

    // Established on a different, healthy host, and usable.
    let sql = liveness_sql(&info);
    let landed = conn
        .fetch_instance_id(sql)
        .await
        .expect("instance-id query after connect failover");
    assert!(
        !landed.eq_ignore_ascii_case(&down),
        "connect failover returned a connection to the unreachable host '{down}'"
    );
    conn.execute(sql)
        .await
        .expect("query on the connect-failover connection");
}

/// Connect failover is off by default: the same unreachable target must simply
/// fail to connect, with no failover attempted.
#[tokio::test]
async fn connect_failover_disabled_by_default_fails_normally() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    ctx.registry.enable_all_connectivity().await;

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
/// `strict-writer`, landing the connection on the actual writer.
///
/// No fault injection: connecting to a reader and attempting a write produces
/// the read-only error deterministically. The wrapper's error manager already
/// classifies it — SQLSTATE 25006 on Postgres, error codes 1290/1836 on MySQL —
/// as `ErrorCategory::ReadOnly`, which is what `strict-writer` keys on.
///
/// This covers the same plugin branch as a writer being demoted during
/// failover, without depending on a connection surviving that demotion.
#[tokio::test]
async fn read_only_error_in_strict_writer_mode_fails_over_to_writer() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    ctx.registry.enable_all_connectivity().await;

    // Connect straight to a reader, but declare strict-writer.
    let reader = ctx
        .util
        .random_reader_instance_id()
        .await
        .expect("reader id");
    let target = instance_target(&info, &reader);
    let (_app, mut conn) = open(&ctx, &target, &[("failoverMode", "strict-writer")]).await;
    let sql = liveness_sql(&info);

    conn.execute(sql)
        .await
        .expect("baseline query on the reader");

    // A write on a reader is rejected as read-only, which in strict-writer mode
    // must trigger failover rather than surfacing the raw error.
    let table = "fo_read_only_probe";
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

/// Failover must not engage when the connection URL is an RDS Proxy endpoint:
/// RDS Proxy does its own failover, so the wrapper has to stay out of the way
/// and let the driver error propagate unchanged.
///
/// The endpoint here is RDS-Proxy-*shaped* rather than a real RDS Proxy: the
/// wrapper's decision is a hostname regex (`is_rds_proxy_dns`), and the Java
/// host registers a matching Docker alias on the first instance's Toxiproxy. So
/// this validates the "failover is disabled for this URL type" branch, not RDS
/// Proxy's own connection semantics.
#[tokio::test]
async fn failover_disabled_for_rds_proxy_endpoint() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    ctx.registry.enable_all_connectivity().await;

    let Ok(target) = rds_proxy_shaped_target(&info) else {
        eprintln!("[skip] no RDS-Proxy-shaped alias available for this environment");
        return;
    };
    let (_app, mut conn) = open(&ctx, &target, &[]).await;
    let sql = liveness_sql(&info);

    conn.execute(sql)
        .await
        .expect("baseline query through the RDS-Proxy-shaped endpoint");

    // The alias fronts the first instance, so cutting that instance cuts this
    // endpoint too.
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

/// Cutting a reader in `strict-reader` mode must move the connection to a
/// *different reader*, not to the writer.
///
/// Needs at least two readers to be meaningful — with only one reader there is
/// nowhere else to land, so the test self-skips. The `test-all-aurora-*` cells
/// provision five instances for this case; the 3-instance multi-az-cluster cells
/// also qualify.
#[tokio::test]
async fn reader_failover_lands_on_a_different_reader() {
    let info = common::env_info();
    let Some(ctx) = reader_setup(&info).await else {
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

    ctx.registry.enable_all_connectivity().await;

    // Connect to one reader, in a mode that must stay on readers.
    let reader = readers[0].clone();
    let target = instance_target(&info, &reader);
    let (_app, mut conn) = open(
        &ctx,
        &target,
        &[
            ("failoverMode", "strict-reader"),
            ("failoverTimeoutMs", SLOW_FAILOVER_TIMEOUT_MS),
        ],
    )
    .await;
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
        "strict-reader landed on the writer '{landed}' instead of another reader"
    );

    // The new reader connection is functional.
    conn.execute(sql)
        .await
        .expect("query on the new reader connection");
}
