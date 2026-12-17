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

//! Proxied / network-outage connectivity tests (Toxiproxy).
//!
//! Connect through a Toxiproxy endpoint, verify a query works, cut connectivity
//! to that instance, verify the next query fails, then restore. Covers both
//! engines; each test self-gates to the engine the environment provisioned.
//!
//! Requires `TEST_ENV_INFO_JSON` (hard-fail, see `common::env_info`) and the
//! `NETWORK_OUTAGES_ENABLED` feature, which is what makes the host provision
//! Toxiproxy at all (soft-skip).
//!
//! The failing query is timeout-wrapped because a poisoned proxy normally
//! surfaces a driver error, but a reconnect attempt can block instead, so
//! [`assert_outage`] accepts either as "not reachable".
//!
//! Connectivity is restored BEFORE the failure assertion, so a panicking
//! assertion cannot leave a proxy poisoned. `enable_connectivity` is idempotent.

mod common;

use std::time::Duration;

use aws_advanced_rust_wrapper_sqlx_mysql::AwsMySqlConnection;
use aws_advanced_rust_wrapper_sqlx_postgres::{App, AwsPgConnection};
use aws_rust_integration_tests::{
    DatabaseEngine, DatabaseEngineDeployment, Target, TestDriver, TestEnvironmentFeatures,
    TestEnvironmentInfo, install_proxied_host_hook, instance_id_sql, proxied_host_pattern,
    proxied_tls_connector, require_driver, require_feature, sqlx_mysql_url, sqlx_pg_url,
    toxiproxy::ProxyRegistry,
};

/// How long to wait for the poisoned query before concluding connectivity is
/// down. Generous enough to avoid flakiness, short enough to keep the test fast.
const POISONED_QUERY_TIMEOUT: Duration = Duration::from_secs(10);

/// The query used to confirm liveness. Prefers the instance-id query (proves a
/// real node), falling back to `SELECT 1`.
fn liveness_sql(info: &TestEnvironmentInfo) -> &'static str {
    instance_id_sql(info.request.engine, info.request.deployment).unwrap_or("SELECT 1")
}

/// Engine-agnostic proxied-test setup: build the proxy registry, resolve the
/// first proxied instance as a connection target, and grab that instance's id.
/// Shared by both engine tests so the (identical) wiring lives in one place.
/// Returns `None` (with a logged reason) when the network-outage feature is off
/// or proxy info is missing — the caller treats that as a skip.
fn proxy_setup(info: &TestEnvironmentInfo) -> Option<(ProxyRegistry, Target, String)> {
    // The two outage tests reach this without going through `proxied_guards`.
    if skip_on_global_database(info) {
        return None;
    }
    if require_feature(info, TestEnvironmentFeatures::NetworkOutagesEnabled).skip_logged() {
        return None;
    }

    let registry = ProxyRegistry::from_env_info(info).expect("build proxy registry");
    let target = Target::from_proxy_instance(info, 0).expect("resolve proxy instance target");
    let instance_id = info
        .proxy_database_info
        .as_ref()
        .and_then(|p| p.database_info.instances.first())
        .map(|i| i.instance_id.clone())
        .expect("proxied instance id");
    Some((registry, target, instance_id))
}

/// Assert a captured poisoned-query outcome represents "connectivity is down".
/// `Ok(Ok(()))` means the query succeeded despite the outage — a test failure.
fn assert_outage(outcome: Result<Result<(), sqlx::Error>, tokio::time::error::Elapsed>) {
    match outcome {
        Ok(Err(_db_err)) => { /* driver surfaced an error — expected */ }
        Err(_elapsed) => { /* blocked past the guard — still "not reachable" */ }
        Ok(Ok(())) => panic!("query unexpectedly succeeded while connectivity was disabled"),
    }
}

#[tokio::test]
async fn pg_proxied_connection_outage() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let Some((registry, target, instance_id)) = proxy_setup(&info) else {
        return;
    };

    let url = sqlx_pg_url(&target);
    let sql = liveness_sql(&info);

    // Run the liveness query on a PG connection.
    async fn run(conn: &mut AwsPgConnection, sql: &str) -> Result<(), sqlx::Error> {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_one(conn)
            .await
            .map(|_| ())
    }

    // Ensure a clean starting state (no leftover toxics from a prior run).
    registry.enable_all_connectivity().await;

    let app = App::new();
    let mut conn = AwsPgConnection::connect(&app, &url)
        .await
        .expect("connect through proxy");

    // 1. Baseline: the query works through the proxy.
    run(&mut conn, sql)
        .await
        .expect("baseline query through proxy should succeed");

    // 2. Cut connectivity to this instance.
    registry
        .disable_connectivity(&instance_id)
        .await
        .expect("disable connectivity");

    // 3. The query should now fail (hang -> timeout, or driver error). Capture
    //    the outcome but DO NOT assert yet — restore connectivity first so a
    //    failed assertion can't leave the proxy poisoned.
    let poisoned_outcome = tokio::time::timeout(POISONED_QUERY_TIMEOUT, run(&mut conn, sql)).await;

    // 4. Restore connectivity (idempotent) BEFORE asserting.
    registry
        .enable_connectivity(&instance_id)
        .await
        .expect("re-enable connectivity");

    // 5. Now assert the poisoned query did not succeed.
    assert_outage(poisoned_outcome);
}

#[tokio::test]
async fn mysql_proxied_connection_outage() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let Some((registry, target, instance_id)) = proxy_setup(&info) else {
        return;
    };

    let url = sqlx_mysql_url(&target);
    let sql = liveness_sql(&info);

    // Run the liveness query on a MySQL connection. Distinct connection type from
    // the PG path (different sqlx `Database`), so the runner is engine-specific.
    async fn run(conn: &mut AwsMySqlConnection, sql: &str) -> Result<(), sqlx::Error> {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_one(conn)
            .await
            .map(|_| ())
    }

    // Ensure a clean starting state (no leftover toxics from a prior run).
    registry.enable_all_connectivity().await;

    let app = App::new();
    let mut conn = AwsMySqlConnection::connect(&app, &url)
        .await
        .expect("connect through proxy");

    // 1. Baseline: the query works through the proxy.
    run(&mut conn, sql)
        .await
        .expect("baseline query through proxy should succeed");

    // 2. Cut connectivity to this instance.
    registry
        .disable_connectivity(&instance_id)
        .await
        .expect("disable connectivity");

    // 3. Poisoned query should fail (timeout or driver error); capture, don't assert yet.
    let poisoned_outcome = tokio::time::timeout(POISONED_QUERY_TIMEOUT, run(&mut conn, sql)).await;

    // 4. Restore connectivity (idempotent) BEFORE asserting.
    registry
        .enable_connectivity(&instance_id)
        .await
        .expect("re-enable connectivity");

    // 5. Assert the poisoned query did not succeed.
    assert_outage(poisoned_outcome);
}

// ═══════════════════════════════════════════════════════════════════════════════
// Proxied endpoint coverage
// ═══════════════════════════════════════════════════════════════════════════════
//
// The two tests above cover a per-instance proxy outage. The rest of this file
// covers the endpoints and mechanisms they leave untested: the cluster and
// reader endpoint proxies, that connectivity actually comes BACK after a
// restore, proxied topology rewriting, and the tokio-postgres driver.

/// Skip a global database, which every connection in this file is the wrong
/// shape for.
///
/// The host pattern here is a single template, and the cluster and reader
/// endpoints these tests dial belong to one regional cluster. A global database
/// needs one template per region, refuses the single-region key outright, and
/// its regional endpoints are not what the cross-region dialect discovers.
/// Proxied coverage for that deployment lives in the global-database failover
/// suite, which builds the per-region patterns.
fn skip_on_global_database(info: &TestEnvironmentInfo) -> bool {
    if info.request.deployment == DatabaseEngineDeployment::AuroraGlobal {
        eprintln!(
            "[skip] deployment AURORA_GLOBAL needs per-region host patterns; \
             the global-database suites cover the proxied path there"
        );
        return true;
    }
    false
}

/// Guard shared by the tests below: proxied endpoints require the
/// network-outage feature, and each test needs a driver the cell enabled.
fn proxied_guards(info: &TestEnvironmentInfo, driver: TestDriver) -> bool {
    if skip_on_global_database(info) {
        return false;
    }
    if require_feature(info, TestEnvironmentFeatures::NetworkOutagesEnabled).skip_logged() {
        return false;
    }
    !require_driver(info, driver).skip_logged()
}

/// The sqlx driver matching the environment's engine.
fn sqlx_driver(info: &TestEnvironmentInfo) -> TestDriver {
    match info.request.engine {
        DatabaseEngine::Pg => TestDriver::SqlxPostgres,
        DatabaseEngine::Mysql => TestDriver::SqlxMysql,
    }
}

/// Decode column 0 of a liveness row as a string. The instance-id query returns
/// text, but the `SELECT 1` fallback returns an integer, so try both and render
/// whichever decodes — the caller always gets a non-empty string.
fn decode_liveness_column_0<'r, R>(row: &'r R) -> Result<String, sqlx::Error>
where
    R: sqlx::Row,
    String: sqlx::decode::Decode<'r, R::Database> + sqlx::types::Type<R::Database>,
    i32: sqlx::decode::Decode<'r, R::Database> + sqlx::types::Type<R::Database>,
    i64: sqlx::decode::Decode<'r, R::Database> + sqlx::types::Type<R::Database>,
    usize: sqlx::ColumnIndex<R>,
{
    // Try text (the instance-id query), then i32 (Postgres `SELECT 1` is INT4),
    // then i64 (MySQL / wider integer columns). sqlx matches the Rust type to
    // the exact SQL type, so i32 and i64 are both needed across engines.
    if let Ok(s) = row.try_get::<String, _>(0) {
        return Ok(s);
    }
    if let Ok(n) = row.try_get::<i32, _>(0) {
        return Ok(n.to_string());
    }
    row.try_get::<i64, _>(0).map(|n| n.to_string())
}

/// Connect through a proxied target with plugins disabled and run `sql`,
/// returning the first column as a string. Engine-dispatched over sqlx.
async fn sqlx_probe(
    info: &TestEnvironmentInfo,
    target: &Target,
    sql: &str,
) -> Result<String, sqlx::Error> {
    match info.request.engine {
        DatabaseEngine::Pg => {
            let app = App::new();
            let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url(target)).await?;
            let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_one(&mut conn)
                .await?;
            decode_liveness_column_0(&row)
        }
        DatabaseEngine::Mysql => {
            let app = aws_advanced_rust_wrapper_sqlx_mysql::App::new();
            let mut conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(target)).await?;
            let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_one(&mut conn)
                .await?;
            decode_liveness_column_0(&row)
        }
    }
}

/// The cluster (writer) endpoint proxy is reachable and serves queries.
#[tokio::test]
async fn proxied_cluster_endpoint_connectivity() {
    let info = common::env_info();
    if !proxied_guards(&info, sqlx_driver(&info)) {
        return;
    }
    let Ok(target) = Target::from_proxy_cluster(&info) else {
        eprintln!("[skip] no proxied cluster endpoint for this deployment");
        return;
    };
    let registry = ProxyRegistry::from_env_info(&info).expect("build proxy registry");
    registry.enable_all_connectivity().await;

    let id = sqlx_probe(&info, &target, liveness_sql(&info))
        .await
        .expect("query through the proxied cluster endpoint");
    assert!(!id.is_empty(), "cluster endpoint returned an empty id");
}

/// The reader (cluster-ro) endpoint proxy is reachable and serves queries.
#[tokio::test]
async fn proxied_reader_endpoint_connectivity() {
    let info = common::env_info();
    if !proxied_guards(&info, sqlx_driver(&info)) {
        return;
    }
    let Ok(target) = Target::from_proxy_reader(&info) else {
        eprintln!("[skip] no proxied reader endpoint for this deployment");
        return;
    };
    let registry = ProxyRegistry::from_env_info(&info).expect("build proxy registry");
    registry.enable_all_connectivity().await;

    let id = sqlx_probe(&info, &target, liveness_sql(&info))
        .await
        .expect("query through the proxied reader endpoint");
    assert!(!id.is_empty(), "reader endpoint returned an empty id");
}

/// Restoring connectivity actually restores it.
///
/// Every other proxied test depends on `enable_connectivity` working, but none
/// of them prove it: they restore and then assert on the *failure*. This closes
/// that loop by reconnecting successfully after the outage is lifted.
#[tokio::test]
async fn proxied_connectivity_restored_after_outage() {
    let info = common::env_info();
    if !proxied_guards(&info, sqlx_driver(&info)) {
        return;
    }
    let Some((registry, target, instance_id)) = proxy_setup(&info) else {
        return;
    };
    registry.enable_all_connectivity().await;
    let sql = liveness_sql(&info);

    sqlx_probe(&info, &target, sql)
        .await
        .expect("baseline query before outage");

    registry
        .disable_connectivity(&instance_id)
        .await
        .expect("disable connectivity");
    let during =
        tokio::time::timeout(POISONED_QUERY_TIMEOUT, sqlx_probe(&info, &target, sql)).await;

    registry
        .enable_connectivity(&instance_id)
        .await
        .expect("re-enable connectivity");

    assert!(
        !matches!(during, Ok(Ok(_))),
        "query unexpectedly succeeded while connectivity was disabled"
    );

    // The point of this test: a fresh connection works again after the restore.
    let id = sqlx_probe(&info, &target, sql)
        .await
        .expect("query should succeed once connectivity is restored");
    assert!(!id.is_empty(), "restored connection returned an empty id");
}

/// Cutting the cluster endpoint proxy stops traffic through that endpoint, and
/// restoring it brings the endpoint back. The only test that disables the
/// cluster-endpoint proxy rather than a per-instance one.
#[tokio::test]
async fn proxied_cluster_endpoint_outage() {
    let info = common::env_info();
    if !proxied_guards(&info, sqlx_driver(&info)) {
        return;
    }
    let Ok(target) = Target::from_proxy_cluster(&info) else {
        eprintln!("[skip] no proxied cluster endpoint for this deployment");
        return;
    };
    let registry = ProxyRegistry::from_env_info(&info).expect("build proxy registry");
    if !registry.has_cluster() {
        eprintln!("[skip] no cluster endpoint proxy registered");
        return;
    }
    registry.enable_all_connectivity().await;
    let sql = liveness_sql(&info);

    sqlx_probe(&info, &target, sql)
        .await
        .expect("baseline query through the cluster endpoint");

    registry
        .disable_cluster_connectivity()
        .await
        .expect("disable cluster endpoint");
    let during =
        tokio::time::timeout(POISONED_QUERY_TIMEOUT, sqlx_probe(&info, &target, sql)).await;

    registry
        .enable_cluster_connectivity()
        .await
        .expect("re-enable cluster endpoint");

    assert!(
        !matches!(during, Ok(Ok(_))),
        "query unexpectedly succeeded while the cluster endpoint was down"
    );
    sqlx_probe(&info, &target, sql)
        .await
        .expect("cluster endpoint should work again after restore");
}

/// Topology discovered through the proxied cluster endpoint resolves to the
/// Toxiproxy endpoints, not the real instances.
///
/// Needs no failover plugin — the host list provider is built from the dialect
/// — and covers the two mechanisms the failover suite depends on:
/// `cluster_instance_host_pattern` rewriting and the `.proxied` host hook.
#[tokio::test]
async fn proxied_topology_resolves_to_proxy_endpoints() {
    let info = common::env_info();
    if !proxied_guards(&info, TestDriver::SqlxPostgres) {
        return;
    }
    let Ok(target) = Target::from_proxy_cluster(&info) else {
        eprintln!("[skip] no proxied cluster endpoint for this deployment");
        return;
    };
    let host_pattern = proxied_host_pattern(&info).expect("build proxied host pattern");
    let registry = ProxyRegistry::from_env_info(&info).expect("build proxy registry");
    registry.enable_all_connectivity().await;
    install_proxied_host_hook();

    // Plugins stay disabled: topology discovery is driven by the host list
    // provider, not by a plugin.
    let url = format!(
        "{}&cluster_instance_host_pattern={}",
        sqlx_pg_url(&target),
        host_pattern.replace('?', "%3F").replace(':', "%3A")
    );
    let app = App::new();
    let conn = AwsPgConnection::connect(&app, &url)
        .await
        .expect("connect through the proxied cluster endpoint");

    let hosts = conn.container().plugin_service().all_hosts();
    assert!(
        !hosts.is_empty(),
        "topology discovery returned no hosts through the proxied endpoint"
    );
    for host in &hosts {
        assert!(
            host.host.ends_with(".proxied"),
            "discovered host '{}' was not rewritten to a proxied endpoint \
             (cluster_instance_host_pattern did not take effect)",
            host.host
        );
    }
    log::info!(
        "[proxied] topology resolved to {} proxied host(s): {:?}",
        hosts.len(),
        hosts.iter().map(|h| &h.host).collect::<Vec<_>>()
    );
}

/// tokio-postgres works through a proxied endpoint.
///
/// The libpq `key=value` form REJECTS unrecognized keys, unlike the sqlx URL
/// path, so this is the only proxied test that fails if a wrapper property is
/// missing from `ALL_WRAPPER_PROPERTIES` rather than silently dropping it.
#[tokio::test]
async fn tokio_postgres_proxied_connectivity() {
    let info = common::env_info();
    if !proxied_guards(&info, TestDriver::TokioPostgres) {
        return;
    }
    let Some((registry, target, _instance_id)) = proxy_setup(&info) else {
        return;
    };
    registry.enable_all_connectivity().await;
    install_proxied_host_hook();

    let host_pattern = proxied_host_pattern(&info).expect("build proxied host pattern");
    // Wrapper-owned keys in libpq form; an unregistered key fails the connection.
    // `wrapper_plugins` is quoted-empty: a bare `wrapper_plugins= ` would, per libpq
    // value rules, swallow the following `cluster_instance_host_pattern=...` token as
    // its value. The quoted empty string pins the value to "" unambiguously.
    let conn_str = format!(
        "host={} port={} user={} password={} dbname={} sslmode=require \
         wrapper_plugins='' cluster_instance_host_pattern={}",
        target.host, target.port, target.user, target.password, target.dbname, host_pattern
    );

    use aws_advanced_rust_wrapper_tokio_postgres::AwsGenericClient;
    let tls = proxied_tls_connector().expect("build proxied TLS connector");
    let app = aws_advanced_rust_wrapper_tokio_postgres::App::new();
    let mut client = aws_advanced_rust_wrapper_tokio_postgres::connect(&app, &conn_str, tls)
        .await
        .unwrap_or_else(|e| panic!("tokio-postgres connect through proxy: {e}"));

    let row = client
        .query_one(liveness_sql(&info), &[])
        .await
        .unwrap_or_else(|e| panic!("liveness query through proxy: {e}"));

    // When the deployment has an instance-id query, column 0 is the (text)
    // instance id; assert it is non-empty. Otherwise the query is the `SELECT 1`
    // fallback, which returns an integer — reading it as text would fail to
    // deserialize, so just confirm a row came back (connectivity is the point).
    if instance_id_sql(info.request.engine, info.request.deployment).is_some() {
        let id: String = row.get(0);
        assert!(!id.is_empty(), "proxied tokio connection returned empty id");
    } else {
        let one: i32 = row.get(0);
        assert_eq!(one, 1, "proxied tokio connection did not return SELECT 1");
    }
}

/// Every proxied instance endpoint is independently reachable.
///
/// The per-instance outage tests only ever touch index 0; this walks the whole
/// list, so a Toxiproxy container that was provisioned but never wired up is
/// caught here rather than showing up as a confusing failure in a failover test.
#[tokio::test]
async fn all_proxied_instances_reachable() {
    let info = common::env_info();
    if !proxied_guards(&info, sqlx_driver(&info)) {
        return;
    }
    let registry = ProxyRegistry::from_env_info(&info).expect("build proxy registry");
    registry.enable_all_connectivity().await;
    let sql = liveness_sql(&info);

    let proxied = &info
        .proxy_database_info
        .as_ref()
        .expect("proxyDatabaseInfo present")
        .database_info
        .instances;

    for index in 0..proxied.len() {
        let target = Target::from_proxy_instance(&info, index).expect("proxied instance target");
        let id = sqlx_probe(&info, &target, sql)
            .await
            .unwrap_or_else(|e| panic!("query through proxied instance {index} failed: {e}"));
        assert!(
            !id.is_empty(),
            "proxied instance {index} returned an empty id"
        );
        log::info!("[proxied] instance[{index}] reachable, reported id={id}");
    }
}
