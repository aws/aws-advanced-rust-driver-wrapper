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

//! PostgreSQL basic connectivity integration tests.
//!
//! Plain-connectivity cases for the two Rust Postgres drivers:
//! `aws-advanced-rust-wrapper-tokio-postgres` and `aws-advanced-rust-wrapper-sqlx-postgres`. Each connects through the
//! wrapper and runs the deployment-appropriate connectivity query plus a
//! parameterized query.
//!
//! Host/container-driven: these require `TEST_ENV_INFO_JSON` from the Java host.
//! Its absence (or a malformed value) is a HARD failure — `common::env_info()`
//! panics — because these tests only ever run under the Java host, so a missing
//! contract is always a real failure, never a skip. They RUN in the PG
//! integration CI cells against a real cluster.
//!
//! Deployment-aware: one body serves AURORA / RDS_MULTI_AZ_CLUSTER /
//! RDS_MULTI_AZ_INSTANCE — the harness resolves the right endpoint and query.

mod common;

use aws_advanced_rust_wrapper_sqlx_postgres::{App as SqlxApp, AwsPgConnection};
use aws_advanced_rust_wrapper_tokio_postgres::{
    App as TokioApp, AwsGenericClient, IsolationLevel, connect,
};
use aws_rust_integration_tests::{
    Target, TestDriver, TestEnvironmentInfo, instance_id_sql, require_driver,
    require_single_region_target, rustls_config, sqlx_pg_url, tokio_conn_str,
};
use tokio_postgres_rustls::MakeRustlsConnect;

/// Run the deployment-appropriate connectivity query on a tokio connection and
/// assert it identifies a real instance. Falls back to `SELECT 1` for
/// deployments without an instance-id query (RDS_MULTI_AZ_INSTANCE).
async fn assert_tokio_connectivity(info: &TestEnvironmentInfo, target: &Target) {
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = TokioApp::new();
    let mut client = connect(&app, &tokio_conn_str(target), tls)
        .await
        .expect("tokio-postgres connect");

    match instance_id_sql(info.request.engine, info.request.deployment) {
        Some(sql) => {
            let row = client.query_one(sql, &[]).await.expect("instance-id query");
            let id: String = row.get(0);
            assert!(!id.is_empty(), "instance id should not be empty");
        }
        None => {
            let row = client
                .query_one("SELECT 1", &[])
                .await
                .expect("SELECT 1 query");
            let value: i32 = row.get(0);
            assert_eq!(value, 1);
        }
    }
}

/// Run the deployment-appropriate connectivity query on a sqlx connection.
async fn assert_sqlx_connectivity(info: &TestEnvironmentInfo, target: &Target) {
    use sqlx::Row;
    let app = SqlxApp::new();
    let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url(target))
        .await
        .expect("sqlx-postgres connect");

    match instance_id_sql(info.request.engine, info.request.deployment) {
        Some(sql) => {
            let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_one(&mut conn)
                .await
                .expect("instance-id query");
            let id: String = row.get(0);
            assert!(!id.is_empty(), "instance id should not be empty");
        }
        None => {
            let row = sqlx::query("SELECT 1")
                .fetch_one(&mut conn)
                .await
                .expect("SELECT 1 query");
            let value: i32 = row.get(0);
            assert_eq!(value, 1);
        }
    }
}

#[tokio::test]
async fn tokio_postgres_connectivity() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged()
        || require_single_region_target(&info).skip_logged()
    {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    assert_tokio_connectivity(&info, &target).await;
}

#[tokio::test]
async fn sqlx_postgres_connectivity() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged()
        || require_single_region_target(&info).skip_logged()
    {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    assert_sqlx_connectivity(&info, &target).await;
}

/// Parameterized query via tokio-postgres
#[tokio::test]
async fn tokio_postgres_parameterized_query() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged()
        || require_single_region_target(&info).skip_logged()
    {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = TokioApp::new();
    let mut client = connect(&app, &tokio_conn_str(&target), tls)
        .await
        .expect("tokio-postgres connect");

    let row = client
        .query_one("SELECT $1::int", &[&42i32])
        .await
        .expect("parameterized query");
    let value: i32 = row.get(0);
    assert_eq!(value, 42);
}

/// SQL-visibility regression check (sqlx): the SQL a query carries must reach the
/// plugin chain (`Execute::sql()` → `with_sql()` → `ctx.current_sql()`), which the
/// transaction analyzer consumes to track state.
///
/// Covers both `Execute::sql()` variants:
/// - raw path (`Either::Left`) — an intentional assertion, so dropping `with_sql`
///   fails a test instead of passing silently via the incidental connectivity coverage;
/// - statement-backed path (`Either::Right`) — a *prepared* `BEGIN` executed through
///   the wrapper. This is the only artifact pinning the (unpinned) upstream
///   `Execute::sql()` behavior for prepared statements.
#[tokio::test]
async fn sqlx_postgres_sql_visibility_transaction_state() {
    use sqlx::{Executor, Statement};
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged()
        || require_single_region_target(&info).skip_logged()
    {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = SqlxApp::new();
    let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url(&target))
        .await
        .expect("sqlx-postgres connect");

    // Raw path (Either::Left): the SQL text is the query itself.
    conn.execute("BEGIN").await.expect("raw BEGIN");
    assert!(
        conn.in_transaction(),
        "raw BEGIN must mark the wrapper in-transaction"
    );
    conn.execute("ROLLBACK").await.expect("raw ROLLBACK");
    assert!(
        !conn.in_transaction(),
        "raw ROLLBACK must clear the in-transaction flag"
    );

    // Statement-backed path (Either::Right): SQL comes from the prepared statement.
    let stmt = conn
        .prepare(sqlx::SqlStr::from_static("BEGIN"))
        .await
        .expect("prepare BEGIN");
    stmt.query()
        .execute(&mut conn)
        .await
        .expect("execute prepared BEGIN");
    assert!(
        conn.in_transaction(),
        "statement-backed BEGIN must mark the wrapper in-transaction"
    );
    conn.execute("ROLLBACK").await.expect("cleanup ROLLBACK");
}

/// SQL-visibility regression check (tokio-postgres): SQL must reach the plugin
/// chain and drive transaction tracking on both the raw and prepared paths.
///
/// - Raw `&str`: `client.execute("BEGIN", ...)` exposes SQL via `str: ToAwsStatement`.
/// - Prepared: `client.prepare("BEGIN")` returns an `AwsStatement` that retains its
///   SQL; executing it exposes that SQL at execute time (the `AwsStatement` path).
#[tokio::test]
async fn tokio_postgres_sql_visibility_transaction_state() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged()
        || require_single_region_target(&info).skip_logged()
    {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = TokioApp::new();
    let mut client = connect(&app, &tokio_conn_str(&target), tls)
        .await
        .expect("tokio-postgres connect");

    // Raw path: SQL is the &str argument.
    client.execute("BEGIN", &[]).await.expect("raw BEGIN");
    assert!(
        client.in_transaction(),
        "raw BEGIN must mark the wrapper in-transaction"
    );
    client.execute("ROLLBACK", &[]).await.expect("raw ROLLBACK");
    assert!(
        !client.in_transaction(),
        "raw ROLLBACK must clear the in-transaction flag"
    );

    // Prepared path: AwsStatement retains its origin SQL, visible at execute time.
    let stmt = client.prepare("BEGIN").await.expect("prepare BEGIN");
    client
        .execute(&stmt, &[])
        .await
        .expect("execute prepared BEGIN");
    assert!(
        client.in_transaction(),
        "prepared BEGIN must mark the wrapper in-transaction"
    );
    client
        .execute("ROLLBACK", &[])
        .await
        .expect("cleanup ROLLBACK");
}

/// `check_connection` reaches the server on a healthy tokio-postgres connection.
#[tokio::test]
async fn tokio_postgres_check_connection() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = TokioApp::new();
    let mut client = connect(&app, &tokio_conn_str(&target), tls)
        .await
        .expect("tokio-postgres connect");

    client
        .check_connection()
        .await
        .expect("check_connection on a healthy connection");
}

/// A built transaction applies its options on the server and is tracked as open
/// until it ends.
#[tokio::test]
async fn tokio_postgres_build_transaction_applies_options() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = TokioApp::new();
    let mut client = connect(&app, &tokio_conn_str(&target), tls)
        .await
        .expect("tokio-postgres connect");

    let mut tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::Serializable)
        .read_only(true)
        .start()
        .await
        .expect("start a serializable read-only transaction");

    let isolation: String = tx
        .query_one("SHOW transaction_isolation", &[])
        .await
        .expect("read isolation level")
        .get(0);
    assert_eq!(isolation, "serializable");
    let read_only: String = tx
        .query_one("SHOW transaction_read_only", &[])
        .await
        .expect("read access mode")
        .get(0);
    assert_eq!(read_only, "on");
    tx.rollback().await.expect("rollback");

    assert!(
        !client.in_transaction(),
        "rollback must clear the in-transaction flag"
    );
}

/// Starting a built transaction while one is already open is refused, so the
/// requested options are never silently dropped.
#[tokio::test]
async fn tokio_postgres_build_transaction_refuses_an_open_transaction() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = TokioApp::new();
    let mut client = connect(&app, &tokio_conn_str(&target), tls)
        .await
        .expect("tokio-postgres connect");

    client.batch_execute("BEGIN").await.expect("raw BEGIN");
    assert!(client.in_transaction());

    let refused = client
        .build_transaction()
        .isolation_level(IsolationLevel::Serializable)
        .start()
        .await
        .is_err();
    assert!(
        refused,
        "a second transaction must not start inside the first"
    );
    assert!(
        client.in_transaction(),
        "the refused start must leave the open transaction tracked"
    );

    client
        .batch_execute("ROLLBACK")
        .await
        .expect("cleanup ROLLBACK");
}

/// A transaction guard dropped without commit or rollback on a direct client is
/// rolled back without waiting for another call on that client. Its insert is
/// gone, no transaction is left open on the server, and a later transaction's
/// commit does not pick up the dropped writes.
#[tokio::test]
async fn tokio_postgres_dropped_transaction_rolls_back() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = TokioApp::new();
    let mut client = connect(&app, &tokio_conn_str(&target), tls)
        .await
        .expect("tokio-postgres connect");

    client
        .batch_execute("CREATE TEMP TABLE dropped_tx (id INT)")
        .await
        .expect("create temp table");

    let backend_pid: i32 = {
        let mut tx = client.transaction().await.expect("begin");
        tx.batch_execute("INSERT INTO dropped_tx (id) VALUES (1)")
            .await
            .expect("insert");
        let pid = tx
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .expect("backend pid")
            .get(0);
        drop(tx);
        pid
    };
    assert!(
        !client.in_transaction(),
        "a dropped guard should not leave a tracked transaction"
    );

    // The ROLLBACK queued by the drop reaches the server without any further
    // call on this client. Watch the backend from a second session.
    let observer_tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let mut observer = connect(&app, &tokio_conn_str(&target), observer_tls)
        .await
        .expect("observer connect");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let row = observer
            .query_one(
                "SELECT state FROM pg_stat_activity WHERE pid = $1",
                &[&backend_pid],
            )
            .await
            .expect("pg_stat_activity query");
        let state: Option<String> = row.get(0);
        if state.as_deref() != Some("idle in transaction") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the dropped transaction is still open on the server"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    // An xid is only assigned inside a transaction that has written; outside one
    // this is NULL, so a non-NULL value means the dropped transaction is still open.
    let row = client
        .query_one("SELECT txid_current_if_assigned()::text", &[])
        .await
        .expect("xid query");
    let xid: Option<String> = row.get(0);
    assert_eq!(xid, None, "the dropped transaction should be rolled back");

    let tx = client.transaction().await.expect("second begin");
    tx.commit().await.expect("second commit");

    let row = client
        .query_one("SELECT COUNT(*) FROM dropped_tx", &[])
        .await
        .expect("row count");
    let count: i64 = row.get(0);
    assert_eq!(count, 0, "the dropped insert must not be committed");
}

/// A closure passed to `execute_with` can borrow the driver client and await
/// calls on it.
#[tokio::test]
async fn tokio_postgres_execute_with_runs_driver_calls() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = TokioApp::new();
    let mut client = connect(&app, &tokio_conn_str(&target), tls)
        .await
        .expect("tokio-postgres connect");

    let value: i32 = client
        .execute_with(|c| {
            Box::pin(async move {
                let row = c.query_one("SELECT $1::int", &[&7i32]).await.map_err(|e| {
                    aws_advanced_rust_wrapper_tokio_postgres::Error::configuration(e.to_string())
                })?;
                Ok(row.get(0))
            })
        })
        .await
        .expect("execute_with query");
    assert_eq!(value, 7);
}

/// A guard whose transaction was ended by a raw `ROLLBACK` run through it must
/// not report a later `commit()` as successful, because nothing was committed.
#[tokio::test]
async fn tokio_postgres_commit_after_raw_rollback_fails() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = TokioApp::new();
    let mut client = connect(&app, &tokio_conn_str(&target), tls)
        .await
        .expect("tokio-postgres connect");
    client
        .batch_execute("CREATE TEMP TABLE raw_rollback_tx (id INT)")
        .await
        .expect("create temp table");

    let mut tx = client.transaction().await.expect("begin");
    tx.batch_execute("INSERT INTO raw_rollback_tx (id) VALUES (1)")
        .await
        .expect("insert");
    tx.batch_execute("ROLLBACK").await.expect("raw ROLLBACK");
    assert!(
        tx.commit().await.is_err(),
        "commit after a raw ROLLBACK must not report success"
    );

    let count: i64 = client
        .query_one("SELECT COUNT(*) FROM raw_rollback_tx", &[])
        .await
        .expect("row count")
        .get(0);
    assert_eq!(count, 0, "the rolled-back insert must not be committed");
}

/// A batch that opens a transaction and then fails reports an error, but its
/// `BEGIN` ran and left the session in an aborted transaction. The wrapper
/// tracks that transaction, so a `ROLLBACK` clears it and the client recovers
/// with the batch's insert undone.
#[tokio::test]
async fn tokio_postgres_failed_begin_batch_is_tracked() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = TokioApp::new();
    let mut client = connect(&app, &tokio_conn_str(&target), tls)
        .await
        .expect("tokio-postgres connect");
    client
        .batch_execute("CREATE TEMP TABLE failed_begin_batch (id INT)")
        .await
        .expect("create temp table");

    let result = client
        .batch_execute("BEGIN; INSERT INTO failed_begin_batch (id) VALUES (1); SELECT 1 / 0")
        .await;
    assert!(result.is_err(), "the batch should fail on division by zero");
    assert!(
        client.in_transaction(),
        "the aborted transaction left by the batch should be tracked"
    );

    client.batch_execute("ROLLBACK").await.expect("ROLLBACK");
    assert!(
        !client.in_transaction(),
        "ROLLBACK should clear the tracked transaction"
    );
    let count: i64 = client
        .query_one("SELECT COUNT(*) FROM failed_begin_batch", &[])
        .await
        .expect("row count")
        .get(0);
    assert_eq!(count, 0, "the batch's insert should be rolled back");
}

/// A row committed through a sqlx guard is visible to another session, and a
/// row rolled back through one is not. The guard used to be dropped before its
/// commit ran, so the commit reported success and the row was discarded.
#[tokio::test]
async fn sqlx_postgres_guard_commit_persists() {
    use sqlx::Executor;
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = SqlxApp::new();
    let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url(&target))
        .await
        .expect("sqlx-postgres connect");
    let mut observer = AwsPgConnection::connect(&app, &sqlx_pg_url(&target))
        .await
        .expect("observer connect");
    let table = "guard_commit_persists_pg";
    conn.execute(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
        .await
        .expect("drop table");
    conn.execute(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE {table} (id INT)"
    )))
    .await
    .expect("create table");

    let mut tx = conn.begin().await.expect("begin");
    (&mut tx)
        .execute(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {table} (id) VALUES (1)"
        )))
        .await
        .expect("insert");
    tx.commit().await.expect("commit");

    let mut tx = conn.begin().await.expect("second begin");
    (&mut tx)
        .execute(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {table} (id) VALUES (2)"
        )))
        .await
        .expect("insert");
    tx.rollback().await.expect("rollback");

    let ids: Vec<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {table} ORDER BY id"
    )))
    .fetch_all(&mut observer)
    .await
    .expect("read rows from another session");
    assert_eq!(ids, vec![1], "only the committed row should be visible");

    conn.execute(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
        .await
        .expect("drop table cleanup");
}

/// A sqlx guard whose transaction was ended by raw SQL run through it:
/// - after a raw `ROLLBACK`, `commit()` fails and the insert is gone;
/// - after a raw `COMMIT`, `commit()` fails but the insert stays committed;
/// - the next `begin()` opens a real transaction. sqlx's own transaction depth
///   is reset when the guard drops; otherwise `begin()` would issue a SAVEPOINT
///   outside any transaction and fail.
#[tokio::test]
async fn sqlx_postgres_guard_ended_by_raw_sql() {
    use sqlx::{Executor, Row};
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = SqlxApp::new();
    let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url(&target))
        .await
        .expect("sqlx-postgres connect");
    conn.execute("CREATE TEMP TABLE raw_end_tx (id INT)")
        .await
        .expect("create temp table");

    let mut tx = conn.begin().await.expect("begin");
    (&mut tx)
        .execute("INSERT INTO raw_end_tx (id) VALUES (1)")
        .await
        .expect("insert");
    (&mut tx).execute("ROLLBACK").await.expect("raw ROLLBACK");
    assert!(
        tx.commit().await.is_err(),
        "commit after a raw ROLLBACK must not report success"
    );

    let mut tx = conn.begin().await.expect("begin after raw ROLLBACK");
    (&mut tx)
        .execute("INSERT INTO raw_end_tx (id) VALUES (2)")
        .await
        .expect("insert");
    (&mut tx).execute("COMMIT").await.expect("raw COMMIT");
    assert!(
        tx.commit().await.is_err(),
        "commit after a raw COMMIT has nothing left to commit"
    );

    let mut tx = conn.begin().await.expect("begin after raw COMMIT");
    (&mut tx)
        .execute("INSERT INTO raw_end_tx (id) VALUES (3)")
        .await
        .expect("insert");
    tx.commit().await.expect("commit");

    let ids: Vec<i32> = sqlx::query("SELECT id FROM raw_end_tx ORDER BY id")
        .fetch_all(&mut conn)
        .await
        .expect("read rows")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(ids, vec![2, 3]);
    assert!(!conn.in_transaction(), "no transaction should be tracked");
}

/// Parameterized query via sqlx-postgres.
#[tokio::test]
async fn sqlx_postgres_parameterized_query() {
    use sqlx::Row;
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged()
        || require_single_region_target(&info).skip_logged()
    {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = SqlxApp::new();
    let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url(&target))
        .await
        .expect("sqlx-postgres connect");

    let row = sqlx::query("SELECT $1::int")
        .bind(42i32)
        .fetch_one(&mut conn)
        .await
        .expect("parameterized query");
    let value: i32 = row.get(0);
    assert_eq!(value, 42);
}

/// A raw `BEGIN` run through the connection leaves a transaction the guard API
/// cannot nest inside, so `begin()` must refuse rather than hand back a guard
/// over the transaction that is already running.
#[tokio::test]
async fn sqlx_postgres_begin_refuses_inside_a_raw_transaction() {
    use sqlx::{Executor, Row};

    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = SqlxApp::new();
    let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url(&target))
        .await
        .expect("sqlx-postgres connect");
    conn.execute("CREATE TEMP TABLE raw_begin_guard (id INT)")
        .await
        .expect("create temp table");

    conn.execute("BEGIN").await.expect("raw BEGIN");
    conn.execute("INSERT INTO raw_begin_guard (id) VALUES (1)")
        .await
        .expect("insert inside the raw transaction");

    {
        let message = conn
            .begin()
            .await
            .expect_err("begin must refuse while a transaction is open")
            .to_string();
        assert!(message.contains("already open"), "{message}");
    }

    // The refusal sent nothing, so the caller can still end its own transaction.
    conn.execute("ROLLBACK").await.expect("raw ROLLBACK");
    let remaining: i64 = sqlx::query("SELECT COUNT(*) FROM raw_begin_guard")
        .fetch_one(&mut conn)
        .await
        .expect("count rows")
        .get(0);
    assert_eq!(remaining, 0, "the refused begin must not have committed");

    let tx = conn
        .begin()
        .await
        .expect("begin once the raw transaction has ended");
    tx.rollback().await.expect("rollback");
}
