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

//! Connection API integration tests.
//!
//! The connection operations that are not queries: the liveness probe, a
//! transaction started from a caller-supplied statement, the prepared-statement
//! cache, and the graceful close. Each routes through the plugin chain, so these
//! are the cases that prove the chain carries a non-query call end to end
//! against a real server.
//!
//! Most cases run with no plugins, which isolates the driver surface. The probe
//! additionally has a case with the failover plugin in the chain, because it is
//! no longer exempt from failover and so now travels that plugin's full execute
//! path.
//!
//! Host/container-driven: these require `TEST_ENV_INFO_JSON` from the Java host.
//! Its absence (or a malformed value) is a HARD failure — `common::env_info()`
//! panics — because these tests only ever run under the Java host, so a missing
//! contract is always a real failure, never a skip.
//!
//! Deployment-agnostic: nothing here needs a reader or a failover API, so the
//! harness-resolved endpoint serves every deployment.

mod common;

use aws_advanced_rust_wrapper_sqlx_mysql::{App as MySqlApp, AwsMySqlConnection};
use aws_advanced_rust_wrapper_sqlx_postgres::{App as PgApp, AwsPgConnection};
use aws_rust_integration_tests::{
    DatabaseEngineDeployment, Target, TestDriver, WrapperOpts, require_deployment_any,
    require_driver, sqlx_mysql_url, sqlx_mysql_url_with_opts, sqlx_pg_url, sqlx_pg_url_with_opts,
};

/// Deployments that give the failover plugin a cluster to resolve a topology
/// from. A single instance has no reader and no cluster endpoint, so a failover
/// chain there would fail for reasons unrelated to the probe.
const CLUSTERED: &[DatabaseEngineDeployment] = &[
    DatabaseEngineDeployment::Aurora,
    DatabaseEngineDeployment::RdsMultiAzCluster,
];

/// Plugin options that put the failover plugin in the chain, so a call routes
/// through its execute path rather than a bare pipeline.
fn failover_opts() -> WrapperOpts {
    WrapperOpts::with_plugins("failover")
}

// =============================================================================
// sqlx-postgres
// =============================================================================

/// The probe reports a live connection, and keeps reporting one across a query.
///
/// Runs with no plugins, so this covers the driver surface only: that the probe
/// reaches the server and comes back. What failover does with a failing probe is
/// a separate concern, covered below.
#[tokio::test]
async fn sqlx_postgres_ping_reports_a_live_connection() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = PgApp::new();
    let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url(&target))
        .await
        .expect("sqlx-postgres connect");

    conn.ping().await.expect("ping a freshly opened connection");

    sqlx::query("SELECT 1")
        .fetch_one(&mut conn)
        .await
        .expect("query between probes");

    conn.ping().await.expect("ping after a query");
}

/// The probe is not exempt from failover, so it travels the plugin's full
/// execute path instead of being handed straight to the driver. On a healthy
/// connection that path must still answer plainly: no connection switch, no
/// failover error, and the connection stays usable afterwards.
///
/// The recovery case — a probe that fails and lets failover replace the
/// connection — needs the writer killed mid-test and belongs with the other
/// outage scenarios in `failover.rs`.
#[tokio::test]
async fn sqlx_postgres_ping_succeeds_through_the_failover_chain() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged()
        || require_deployment_any(&info, CLUSTERED).skip_logged()
    {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = PgApp::new();
    let mut conn =
        AwsPgConnection::connect(&app, &sqlx_pg_url_with_opts(&target, &failover_opts()))
            .await
            .expect("sqlx-postgres connect with the failover plugin");

    conn.ping()
        .await
        .expect("a healthy connection must probe cleanly through the failover chain");

    sqlx::query("SELECT 1")
        .fetch_one(&mut conn)
        .await
        .expect("the connection stays usable after the probe");
}

/// `begin_with` runs the statement it was given, not a plain `BEGIN`, and still
/// marks the wrapper in-transaction so plugins that gate on transaction state
/// see it. The isolation level is read back from the server, because that is the
/// only thing that distinguishes the two.
#[tokio::test]
async fn sqlx_postgres_begin_with_applies_the_supplied_statement() {
    use sqlx::Row;
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = PgApp::new();
    let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url(&target))
        .await
        .expect("sqlx-postgres connect");

    assert!(
        !conn.is_in_transaction(),
        "a freshly opened connection must not be in a transaction"
    );

    let mut tx = conn
        .begin_with("BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY")
        .await
        .expect("begin_with a serializable read-only transaction");

    let row = sqlx::query("SHOW transaction_isolation")
        .fetch_one(&mut tx)
        .await
        .expect("read the isolation level");
    let level: String = row.get(0);
    assert_eq!(
        level, "serializable",
        "begin_with must apply the isolation level it was given"
    );

    tx.rollback().await.expect("rollback");

    assert!(
        !conn.is_in_transaction(),
        "rollback must clear the tracked transaction state"
    );
}

/// Preparing a statement populates the connection's cache and clearing it
/// empties the cache. Both calls route through the plugin chain.
#[tokio::test]
async fn sqlx_postgres_statement_cache_fills_and_clears() {
    use sqlx::Executor;
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = PgApp::new();
    let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url(&target))
        .await
        .expect("sqlx-postgres connect");

    // Measured as a delta rather than against zero: whether opening a connection
    // prepares anything of its own is the driver's business, not this test's.
    let before = conn.cached_statements_size();
    conn.prepare(sqlx::SqlStr::from_static("SELECT $1::int"))
        .await
        .expect("prepare caches the statement");
    assert!(
        conn.cached_statements_size() > before,
        "preparing a statement must populate the cache"
    );

    conn.clear_cached_statements()
        .await
        .expect("clear the statement cache");
    assert_eq!(
        conn.cached_statements_size(),
        0,
        "clearing must empty the cache"
    );
}

/// A graceful close succeeds and the server releases the backend at once, which
/// a second connection observes by the pid's absence from `pg_stat_activity`.
/// Dropping the connection would free it eventually; terminating is what makes
/// it immediate, and that is the part worth asserting.
#[tokio::test]
async fn sqlx_postgres_close_terminates_the_server_backend() {
    use sqlx::Row;
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let url = sqlx_pg_url(&target);
    let app = PgApp::new();

    // Both connections resolve the same endpoint, so the observer can see the
    // subject's backend.
    let mut observer = AwsPgConnection::connect(&app, &url)
        .await
        .expect("observer connect");
    let mut subject = AwsPgConnection::connect(&app, &url)
        .await
        .expect("subject connect");

    let pid: i32 = sqlx::query("SELECT pg_backend_pid()")
        .fetch_one(&mut subject)
        .await
        .expect("read the subject's backend pid")
        .get(0);

    subject.close().await.expect("graceful close");

    let still_there: i64 = sqlx::query("SELECT count(*) FROM pg_stat_activity WHERE pid = $1")
        .bind(pid)
        .fetch_one(&mut observer)
        .await
        .expect("look the backend up")
        .get(0);
    assert_eq!(
        still_there, 0,
        "close must terminate the server backend, not leave it to time out"
    );
}

// =============================================================================
// sqlx-mysql
// =============================================================================

/// The probe reports a live connection, and keeps reporting one across a query.
///
/// Runs with no plugins, so this covers the driver surface only: that the probe
/// reaches the server and comes back.
#[tokio::test]
async fn sqlx_mysql_ping_reports_a_live_connection() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = MySqlApp::new();
    let mut conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(&target))
        .await
        .expect("sqlx-mysql connect");

    conn.ping().await.expect("ping a freshly opened connection");

    sqlx::query("SELECT 1")
        .fetch_one(&mut conn)
        .await
        .expect("query between probes");

    conn.ping().await.expect("ping after a query");
}

/// The MySQL twin of the failover-chain probe: a healthy connection must answer
/// plainly even though the probe now travels the plugin's full execute path.
#[tokio::test]
async fn sqlx_mysql_ping_succeeds_through_the_failover_chain() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged()
        || require_deployment_any(&info, CLUSTERED).skip_logged()
    {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = MySqlApp::new();
    let mut conn =
        AwsMySqlConnection::connect(&app, &sqlx_mysql_url_with_opts(&target, &failover_opts()))
            .await
            .expect("sqlx-mysql connect with the failover plugin");

    conn.ping()
        .await
        .expect("a healthy connection must probe cleanly through the failover chain");

    sqlx::query("SELECT 1")
        .fetch_one(&mut conn)
        .await
        .expect("the connection stays usable after the probe");
}

/// MySQL's `BEGIN` takes no transaction modes, so `begin_with` is given a
/// `START TRANSACTION`. The read-only mode is asserted by the server rejecting a
/// write, which is what proves the supplied statement was the one that ran.
#[tokio::test]
async fn sqlx_mysql_begin_with_starts_a_read_only_transaction() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = MySqlApp::new();
    let mut conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(&target))
        .await
        .expect("sqlx-mysql connect");

    assert!(
        !conn.is_in_transaction(),
        "a freshly opened connection must not be in a transaction"
    );

    let mut tx = conn
        .begin_with("START TRANSACTION READ ONLY")
        .await
        .expect("begin_with a read-only transaction");
    let write = sqlx::query("CREATE TEMPORARY TABLE connection_api_probe (id INT)")
        .execute(&mut tx)
        .await;
    assert!(
        write.is_err(),
        "a read-only transaction must reject a write"
    );
    tx.rollback().await.expect("rollback");

    assert!(
        !conn.is_in_transaction(),
        "rollback must clear the tracked transaction state"
    );
}

/// Preparing a statement populates the connection's cache, clearing it empties
/// the cache, and the graceful close succeeds. Both cache calls and the close
/// route through the plugin chain.
///
/// The server-side effect of the close is asserted for Postgres only: the MySQL
/// equivalent would read `information_schema.processlist`, which needs the
/// PROCESS privilege the test user is not guaranteed to hold.
#[tokio::test]
async fn sqlx_mysql_statement_cache_and_close() {
    use sqlx::Executor;
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = MySqlApp::new();
    let mut conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(&target))
        .await
        .expect("sqlx-mysql connect");

    // Measured as a delta rather than against zero: whether opening a connection
    // prepares anything of its own is the driver's business, not this test's.
    let before = conn.cached_statements_size();
    conn.prepare(sqlx::SqlStr::from_static("SELECT ?"))
        .await
        .expect("prepare caches the statement");
    assert!(
        conn.cached_statements_size() > before,
        "preparing a statement must populate the cache"
    );

    conn.clear_cached_statements()
        .await
        .expect("clear the statement cache");
    assert_eq!(
        conn.cached_statements_size(),
        0,
        "clearing must empty the cache"
    );

    conn.close().await.expect("graceful close");
}
