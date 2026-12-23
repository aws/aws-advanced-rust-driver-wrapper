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

//! Connection lifetime plugin integration tests.
//!
//! Each test opens a connection with `wrapper_plugins=connection_lifetime` and a
//! short lifetime, waits past it, and asserts which `ConnectionLifetimeError` the
//! next call returns. The server backend pid (`pg_backend_pid()` or
//! `CONNECTION_ID()`) shows whether the physical connection changed.
//!
//! Runs on Aurora, Multi-AZ DB cluster and Multi-AZ DB instance, under whichever
//! driver the cell enables. The unreachable-host case also needs
//! `NETWORK_OUTAGES_ENABLED` and a cluster deployment, and connects through the
//! first instance's Toxiproxy endpoint.

mod common;

use std::time::Duration;

use aws_advanced_rust_wrapper_tokio_postgres::{ConnectionLifetimeError, Error};
use aws_rust_integration_tests::{
    DatabaseEngine, DatabaseEngineDeployment, Target, TestDriver, TestEnvironmentFeatures,
    TestEnvironmentInfo, WrapperOpts, allowed_drivers, failover_conn_str,
    install_proxied_host_hook, instance_id_sql, proxied_host_pattern, require_deployment_any,
    require_feature, require_single_region_target, sqlx_mysql_url_with_opts, sqlx_pg_url_with_opts,
    tokio_conn_str_with_opts, toxiproxy::ProxyRegistry,
};
use common::{ProxiedTls, TestApp, TestConn, TestError, VerifyingTls};

const PLUGIN: &str = "connection_lifetime";
const LIFETIME_MS: u64 = 15_000;
const PAST_LIFETIME: Duration = Duration::from_millis(LIFETIME_MS + 2_000);

/// Sorted by plugin weight, so the lifetime check is the outermost of the three.
const PARKING_PLUGINS: &str = "connection_lifetime,sql_parser,auto_read_write_splitting";
/// Long enough that the writer can sit on one side of the limit and the reader
/// on the other, with room for the connect cost and for slow queries on either.
const PARKED_LIFETIME_MS: u64 = 30_000;
/// Leaves the writer inside its lifetime when the read parks it.
const BEFORE_PARK: Duration = Duration::from_secs(20);
/// Takes the writer past its lifetime while the reader stays well inside its own.
const AFTER_PARK: Duration = Duration::from_secs(12);
/// A write both engines accept. The primary key is required because RDS
/// multi-az clusters enforce `sql_require_primary_key`.
const WRITE_SQL: &str = "CREATE TEMPORARY TABLE IF NOT EXISTS lifetime_write (id INT PRIMARY KEY)";

/// Bounds a reconnect to the unreachable host, so it fails rather than hangs.
const CONNECT_TIMEOUT_MS: &str = "5000";
/// Outer guard on each call while the host is unreachable.
const OUTAGE_CALL_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Expired,
    Success,
    Failed,
}

/// The lifetime outcome carried by `err`, if it is one.
fn lifetime_kind(err: &TestError) -> Option<Kind> {
    let le = match err {
        // Both sqlx crates box the error the same way, so either accessor works.
        TestError::Sqlx(e) => {
            aws_advanced_rust_wrapper_sqlx_postgres::as_connection_lifetime_error(e)?
        }
        TestError::Plugin(Error::ConnectionLifetime(le)) => le,
        TestError::Plugin(_) => return None,
    };
    match le {
        ConnectionLifetimeError::Expired => Some(Kind::Expired),
        ConnectionLifetimeError::Success => Some(Kind::Success),
        ConnectionLifetimeError::Failed { .. } => Some(Kind::Failed),
        _ => panic!("unrecognized connection lifetime outcome: {le}"),
    }
}

fn assert_lifetime_error(result: Result<String, TestError>, expected: Kind, step: &str) {
    match result {
        Ok(_) => panic!("{step}: the query succeeded; expected {expected:?}"),
        Err(e) => assert_eq!(
            lifetime_kind(&e),
            Some(expected),
            "{step}: unexpected error: {}",
            e.describe()
        ),
    }
}

/// Returns the backend process id as text, so one decoder serves both engines.
fn backend_pid_sql(info: &TestEnvironmentInfo) -> &'static str {
    match info.request.engine {
        DatabaseEngine::Pg => "SELECT pg_backend_pid()::text",
        DatabaseEngine::Mysql => "SELECT CAST(CONNECTION_ID() AS CHAR)",
    }
}

async fn backend_pid<T>(
    conn: &mut TestConn<T>,
    info: &TestEnvironmentInfo,
) -> Result<String, TestError>
where
    T: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send + 'static,
    T::TlsConnect: Send,
    <T::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    conn.fetch_instance_id(backend_pid_sql(info)).await
}

fn lifetime_opts(action: &str) -> WrapperOpts {
    WrapperOpts::with_plugins(PLUGIN)
        .prop("connection_lifetime_ms", LIFETIME_MS.to_string())
        .prop("connection_lifetime_action", action)
}

/// Gate on a single-region deployment and pick the cell's driver.
fn setup(info: &TestEnvironmentInfo) -> Option<TestDriver> {
    if require_single_region_target(info).skip_logged() {
        return None;
    }
    let driver = allowed_drivers(info).first().copied();
    if driver.is_none() {
        eprintln!("[skip] no driver enabled for this environment");
    }
    driver
}

/// Open a connection to the environment's endpoint with the given options.
async fn open(
    info: &TestEnvironmentInfo,
    driver: TestDriver,
    opts: &WrapperOpts,
) -> (TestApp<VerifyingTls>, TestConn<VerifyingTls>, String) {
    let target = Target::from_env_info(info).expect("resolve connection target");
    let conn_str = match driver {
        TestDriver::TokioPostgres => tokio_conn_str_with_opts(&target, opts),
        TestDriver::SqlxPostgres => sqlx_pg_url_with_opts(&target, opts),
        TestDriver::SqlxMysql => sqlx_mysql_url_with_opts(&target, opts),
    };
    let app = TestApp::verifying(driver);
    let conn = app
        .connect(&conn_str)
        .await
        .unwrap_or_else(|e| panic!("connect with the connection lifetime plugin: {e}"));
    (app, conn, conn_str)
}

/// An expired connection is replaced, the pending call fails with `Success`,
/// and the retried call runs on a new session.
#[tokio::test]
async fn reconnect_after_lifetime_replaces_physical_connection() {
    let info = common::env_info();
    let Some(driver) = setup(&info) else {
        return;
    };
    let (_app, mut conn, _) = open(&info, driver, &lifetime_opts("reconnect")).await;
    let initial = backend_pid(&mut conn, &info)
        .await
        .expect("initial backend pid");

    tokio::time::sleep(PAST_LIFETIME).await;

    assert_lifetime_error(
        backend_pid(&mut conn, &info).await,
        Kind::Success,
        "first call after lifetime",
    );
    let replacement = backend_pid(&mut conn, &info)
        .await
        .expect("retried call on the replacement connection");
    assert!(
        initial != replacement,
        "reconnect kept the same server session"
    );
}

/// An expired connection is closed and every later call fails with `Expired`.
/// A new connection recovers on a new session.
#[tokio::test]
async fn close_after_lifetime_closes_connection_until_replaced() {
    let info = common::env_info();
    let Some(driver) = setup(&info) else {
        return;
    };
    let (app, mut conn, conn_str) = open(&info, driver, &lifetime_opts("close")).await;
    let initial = backend_pid(&mut conn, &info)
        .await
        .expect("initial backend pid");

    tokio::time::sleep(PAST_LIFETIME).await;

    assert_lifetime_error(
        backend_pid(&mut conn, &info).await,
        Kind::Expired,
        "first call after lifetime",
    );
    assert_lifetime_error(
        backend_pid(&mut conn, &info).await,
        Kind::Expired,
        "second call after close",
    );

    // A closed connection cannot be reopened; open a new one.
    drop(conn);
    let mut conn = app
        .connect(&conn_str)
        .await
        .unwrap_or_else(|e| panic!("open a new connection after close: {e}"));
    let recovered = backend_pid(&mut conn, &info)
        .await
        .expect("backend pid on the new connection");
    assert!(
        initial != recovered,
        "new connection reused the closed session"
    );
}

/// The action waits for an open transaction to end: the transaction commits on
/// the session it started on, and the first call after the commit reconnects.
#[tokio::test]
async fn reconnect_during_transaction_defers_until_transaction_ends() {
    let info = common::env_info();
    let Some(driver) = setup(&info) else {
        return;
    };
    let (_app, mut conn, _) = open(&info, driver, &lifetime_opts("reconnect")).await;

    conn.execute("BEGIN").await.expect("begin transaction");
    assert!(
        conn.in_transaction(),
        "the wrapper did not record the open transaction"
    );
    let tx_pid = backend_pid(&mut conn, &info)
        .await
        .expect("backend pid inside the transaction");

    tokio::time::sleep(PAST_LIFETIME).await;

    let still = backend_pid(&mut conn, &info)
        .await
        .expect("query inside the transaction after lifetime");
    assert!(tx_pid == still, "the transaction moved to another session");
    conn.execute("COMMIT").await.expect("commit after lifetime");

    assert_lifetime_error(
        backend_pid(&mut conn, &info).await,
        Kind::Success,
        "first call after commit",
    );
    let replacement = backend_pid(&mut conn, &info)
        .await
        .expect("retried call on the replacement connection");
    assert!(
        tx_pid != replacement,
        "reconnect kept the same server session"
    );
}

/// While the host is unreachable every call fails with `Failed` and the expired
/// connection is never used. Once the host is back the next call reconnects.
#[tokio::test]
async fn reconnect_host_unreachable_retries_until_host_returns() {
    let info = common::env_info();
    let Some(driver) = setup(&info) else {
        return;
    };
    if require_feature(&info, TestEnvironmentFeatures::NetworkOutagesEnabled).skip_logged() {
        return;
    }
    // A Multi-AZ DB instance has no proxied instance endpoints to cut.
    if require_deployment_any(
        &info,
        &[
            DatabaseEngineDeployment::Aurora,
            DatabaseEngineDeployment::RdsMultiAzCluster,
        ],
    )
    .skip_logged()
    {
        return;
    }

    install_proxied_host_hook();
    let registry = ProxyRegistry::from_env_info(&info).expect("build proxy registry");
    registry.enable_all_connectivity().await;
    let target = Target::from_proxy_instance(&info, 0).expect("resolve proxy instance target");
    let instance_id = info
        .proxy_database_info
        .as_ref()
        .and_then(|p| p.database_info.instances.first())
        .map(|i| i.instance_id.clone())
        .expect("proxied instance id");
    let host_pattern = proxied_host_pattern(&info).expect("build proxied host pattern");
    let conn_str = failover_conn_str(
        driver,
        &target,
        &host_pattern,
        PLUGIN,
        &[
            ("connection_lifetime_ms", &LIFETIME_MS.to_string()),
            ("connection_lifetime_action", "reconnect"),
            ("connect_timeout", CONNECT_TIMEOUT_MS),
        ],
    );
    let app = TestApp::<ProxiedTls>::proxied(driver);
    let mut conn = app
        .connect(&conn_str)
        .await
        .unwrap_or_else(|e| panic!("connect through proxy: {e}"));
    backend_pid(&mut conn, &info)
        .await
        .expect("initial backend pid");

    tokio::time::sleep(PAST_LIFETIME).await;

    registry
        .disable_connectivity(&instance_id)
        .await
        .expect("disable connectivity");
    // Capture both outcomes and restore connectivity before asserting, so a
    // failed assertion cannot leave the proxy disabled.
    let first = tokio::time::timeout(OUTAGE_CALL_TIMEOUT, backend_pid(&mut conn, &info)).await;
    let second = tokio::time::timeout(OUTAGE_CALL_TIMEOUT, backend_pid(&mut conn, &info)).await;
    registry
        .enable_connectivity(&instance_id)
        .await
        .expect("re-enable connectivity");

    for (step, outcome) in [
        ("first call during outage", first),
        ("second call during outage", second),
    ] {
        let result = outcome.unwrap_or_else(|_| panic!("{step}: timed out; expected Failed"));
        assert_lifetime_error(result, Kind::Failed, step);
    }

    assert_lifetime_error(
        backend_pid(&mut conn, &info).await,
        Kind::Success,
        "first call after connectivity returns",
    );
    backend_pid(&mut conn, &info)
        .await
        .expect("retried call on the replacement connection");
}

/// A connection that another plugin parks and later restores keeps its own age.
///
/// Read/write splitting parks the writer when a read moves to a reader, then
/// hands the parked connection back without opening a new one. The lifetime has
/// to be measured from when that writer was opened; measuring it from when the
/// writer came back lets an expired physical connection keep serving queries,
/// which is what the lifetime limit exists to prevent.
///
/// Needs two instances, so the read has a reader to move to.
#[tokio::test]
async fn parked_connection_keeps_its_own_age() {
    let info = common::env_info();
    let Some(driver) = setup(&info) else {
        return;
    };
    // Read/write splitting needs a topology, and the instance-id query it reads
    // the landing host with only exists on these deployments.
    if require_deployment_any(
        &info,
        &[
            DatabaseEngineDeployment::Aurora,
            DatabaseEngineDeployment::RdsMultiAzCluster,
        ],
    )
    .skip_logged()
    {
        return;
    }
    let instances = info.database_info.instances.len();
    if instances < 2 {
        eprintln!("[skip] needs at least 2 instances, got {instances}");
        return;
    }

    // A `/*@keep*/` hint keeps this query from routing the connection, so
    // reading where the connection landed does not move it.
    let keep_sql = format!(
        "/*@keep*/ {}",
        instance_id_sql(info.request.engine, info.request.deployment)
            .expect("Aurora and multi-az-cluster have an instance-id query")
    );
    let opts = WrapperOpts::with_plugins(PARKING_PLUGINS)
        .prop("connection_lifetime_ms", PARKED_LIFETIME_MS.to_string())
        .prop("connection_lifetime_action", "reconnect");
    let (_app, mut conn, _) = open(&info, driver, &opts).await;

    // The writer connection opens here, so its lifetime starts now.
    let writer = conn
        .fetch_instance_id(&keep_sql)
        .await
        .expect("writer instance id");

    tokio::time::sleep(BEFORE_PARK).await;

    // Still inside the writer's lifetime, so this read routes instead of
    // triggering the action. It parks the writer and starts the reader's own
    // lifetime.
    conn.execute("SELECT 1").await.expect("plain read");
    let reader = conn
        .fetch_instance_id(&keep_sql)
        .await
        .expect("reader instance id");
    assert!(
        !writer.eq_ignore_ascii_case(&reader),
        "the read stayed on the writer, so no connection was parked"
    );

    tokio::time::sleep(AFTER_PARK).await;

    // The reader is still inside its own lifetime, so the write routes and
    // restores the parked writer without opening a connection.
    conn.execute(WRITE_SQL)
        .await
        .expect("write restores the parked writer");

    // The restored writer has been open for longer than the lifetime, so the
    // next call must run the action rather than reach the database.
    assert_lifetime_error(
        conn.fetch_instance_id(&keep_sql).await,
        Kind::Success,
        "first call after the parked writer came back",
    );
    let replacement = conn
        .fetch_instance_id(&keep_sql)
        .await
        .expect("retried call on the replacement connection");
    assert!(
        replacement.eq_ignore_ascii_case(&writer),
        "the reconnect left the connection on '{replacement}' rather than the original host"
    );
}
