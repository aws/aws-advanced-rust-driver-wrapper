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

//! Live external-pool integration tests for `aws-advanced-rust-wrapper-deadpool-tokio-postgres`.
//!
//! Recycle tests compare `pg_backend_pid()` across checkouts, because a failed
//! recycle silently replaces the connection with a new one that still answers
//! queries.

mod common;

use std::sync::Arc;
use std::time::Duration;

use aws_advanced_rust_wrapper_deadpool_tokio_postgres::{AwsPostgresPool, AwsPostgresPoolConfig};
use aws_advanced_rust_wrapper_tokio_postgres::{App, AwsClient, AwsGenericClient};
use aws_rust_integration_tests::{
    Target, TestDriver, TestEnvironmentInfo, instance_id_sql, require_driver, rustls_config,
    tokio_conn_str,
};
use deadpool::managed::{PoolError, TimeoutType, Timeouts};
use rstest::rstest;
use sqlx::AssertSqlSafe;
use sqlx::{Connection, Executor, PgConnection};
use tokio_postgres_rustls::MakeRustlsConnect;

type Client = AwsClient<MakeRustlsConnect>;

const TERMINATE_TIMEOUT: Duration = Duration::from_secs(10);
const TERMINATE_POLL: Duration = Duration::from_millis(200);

/// Query the instance id, or `SELECT 1` on deployments without one.
async fn assert_pooled_query(info: &TestEnvironmentInfo, client: &mut Client) {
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

fn build_pool(target: &Target, max_size: usize) -> AwsPostgresPool<MakeRustlsConnect> {
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    AwsPostgresPoolConfig::new(tokio_conn_str(target), tls, Arc::new(App::new()))
        .max_size(max_size)
        .build()
        .expect("build pool")
}

async fn backend_pid(client: &mut Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("backend pid query")
        .get(0)
}

/// `now()` is fixed for the life of a transaction, so two reads separated by a
/// pause are equal only inside an explicit transaction.
async fn in_open_transaction(client: &mut Client) -> bool {
    async fn read_now(client: &mut Client) -> String {
        client
            .query_one("SELECT now()::text", &[])
            .await
            .expect("now() query")
            .get(0)
    }
    let before = read_now(client).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    before == read_now(client).await
}

async fn application_name(client: &mut Client) -> String {
    client
        .query_one("SELECT current_setting('application_name')", &[])
        .await
        .expect("application_name query")
        .get(0)
}

async fn row_count(client: &mut Client, table: &str) -> i64 {
    client
        .query_one(format!("SELECT COUNT(*) FROM {table}").as_str(), &[])
        .await
        .expect("row count query")
        .get(0)
}

/// An unpooled connection for setup and cleanup.
async fn direct_connection(target: &Target) -> PgConnection {
    let url = format!(
        "postgres://{}:{}@{}:{}/{}?sslmode=require",
        target.user, target.password, target.host, target.port, target.dbname
    );
    PgConnection::connect(&url)
        .await
        .expect("direct admin connection")
}

/// Unique per run, so parallel tests and reruns never share a table.
fn unique_table() -> String {
    format!("external_pool_tx_{}", uuid::Uuid::new_v4().simple())
}

/// How a test ends the transaction it opens on a pooled connection.
#[derive(Debug, Clone, Copy)]
enum Finish {
    Commit,
    Rollback,
    /// Drop the transaction guard without committing.
    Drop,
}

impl Finish {
    fn expected_rows(self) -> i64 {
        match self {
            Finish::Commit => 1,
            Finish::Rollback | Finish::Drop => 0,
        }
    }
}

/// Terminate backend `pid` and wait until it is gone.
async fn terminate_backend(target: &Target, pid: i32) {
    let mut admin = direct_connection(target).await;

    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .fetch_one(&mut admin)
        .await
        .expect("pg_terminate_backend");
    assert!(terminated, "pg_terminate_backend({pid}) returned false");

    let deadline = tokio::time::Instant::now() + TERMINATE_TIMEOUT;
    loop {
        let alive: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)")
                .bind(pid)
                .fetch_one(&mut admin)
                .await
                .expect("pg_stat_activity query");
        if !alive {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "backend {pid} still alive after termination"
        );
        tokio::time::sleep(TERMINATE_POLL).await;
    }
}

#[tokio::test]
async fn external_pool_tokio_postgres_create_and_query() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 4);

    let mut obj = pool.get().await.expect("checkout");
    assert_pooled_query(&info, &mut obj).await;
}

#[tokio::test]
async fn external_pool_tokio_postgres_recycle_reuse() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);

    let first_pid = {
        let mut obj = pool.get().await.expect("first checkout");
        backend_pid(&mut obj).await
    };

    let mut obj = pool.get().await.expect("second checkout");
    assert_eq!(
        first_pid,
        backend_pid(&mut obj).await,
        "second checkout should reuse the recycled connection"
    );
}

#[tokio::test]
async fn external_pool_tokio_postgres_recycle_preserves_session_settings() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);

    let first_pid = {
        let mut obj = pool.get().await.expect("first checkout");
        obj.batch_execute("SET application_name = 'external_pool_kept'")
            .await
            .expect("SET application_name");
        assert_eq!(application_name(&mut obj).await, "external_pool_kept");
        backend_pid(&mut obj).await
    };

    let mut obj = pool.get().await.expect("second checkout");
    assert_eq!(
        first_pid,
        backend_pid(&mut obj).await,
        "second checkout should reuse the recycled connection"
    );
    assert_eq!(
        application_name(&mut obj).await,
        "external_pool_kept",
        "recycle should leave application session settings in place"
    );
}

#[tokio::test]
async fn external_pool_tokio_postgres_recycle_rolls_back_open_transaction() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);

    let first_pid = {
        let mut obj = pool.get().await.expect("first checkout");
        obj.batch_execute("BEGIN").await.expect("BEGIN");
        assert!(
            in_open_transaction(&mut obj).await,
            "transaction probe should detect the open transaction"
        );
        backend_pid(&mut obj).await
    };

    let mut obj = pool.get().await.expect("second checkout");
    assert_eq!(
        first_pid,
        backend_pid(&mut obj).await,
        "second checkout should reuse the recycled connection"
    );
    assert!(
        !in_open_transaction(&mut obj).await,
        "recycle should roll back the open transaction"
    );
}

/// The session's state as reported by `pg_stat_activity`, read from a separate
/// connection (for example `idle` or `idle in transaction (aborted)`).
async fn backend_state(admin: &mut PgConnection, pid: i32) -> String {
    sqlx::query_scalar("SELECT state FROM pg_stat_activity WHERE pid = $1")
        .bind(pid)
        .fetch_one(admin)
        .await
        .expect("pg_stat_activity state query")
}

/// A borrower that leaves an aborted transaction opened with raw SQL (a
/// statement failed inside it) returns a connection that only accepts
/// `ROLLBACK`. Recycle's rollback resets it, so the next checkout reuses the
/// same connection instead of the pool discarding it and opening a new one.
#[tokio::test]
async fn external_pool_tokio_postgres_recycle_reuses_aborted_transaction() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);
    let mut admin = direct_connection(&target).await;

    let first_pid = {
        let mut obj = pool.get().await.expect("first checkout");
        let pid = backend_pid(&mut obj).await;
        obj.batch_execute("BEGIN").await.expect("BEGIN");
        obj.batch_execute("SELECT 1 / 0")
            .await
            .expect_err("division by zero should fail and abort the transaction");
        pid
    };
    assert_eq!(
        backend_state(&mut admin, first_pid).await,
        "idle in transaction (aborted)",
        "the borrower should leave the session aborted"
    );

    let mut obj = pool.get().await.expect("second checkout");
    assert_eq!(
        first_pid,
        backend_pid(&mut obj).await,
        "second checkout should reuse the connection, not replace it"
    );
    assert_eq!(
        backend_state(&mut admin, first_pid).await,
        "idle",
        "recycle should roll back the aborted transaction"
    );
    assert!(
        !in_open_transaction(&mut obj).await,
        "no transaction should be open after recycle"
    );
}

/// However the transaction ends, the next checkout reuses the connection with
/// no transaction open or tracked, and only a commit is visible to others.
#[rstest]
#[case::commit(Finish::Commit)]
#[case::rollback(Finish::Rollback)]
#[case::drop(Finish::Drop)]
#[tokio::test]
async fn external_pool_tokio_postgres_transaction_outcome(#[case] finish: Finish) {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);
    let table = unique_table();

    let first_pid = {
        let mut obj = pool.get().await.expect("first checkout");
        obj.batch_execute(&format!("CREATE TABLE {table} (id INT PRIMARY KEY)"))
            .await
            .expect("create table");

        let mut tx = obj.transaction().await.expect("begin");
        tx.batch_execute(&format!("INSERT INTO {table} (id) VALUES (1)"))
            .await
            .expect("insert");
        match finish {
            Finish::Commit => tx.commit().await.expect("commit"),
            Finish::Rollback => tx.rollback().await.expect("rollback"),
            Finish::Drop => drop(tx),
        }
        backend_pid(&mut obj).await
    };

    let mut obj = pool.get().await.expect("second checkout");
    assert_eq!(
        first_pid,
        backend_pid(&mut obj).await,
        "second checkout should reuse the recycled connection"
    );
    assert!(
        !obj.in_transaction(),
        "wrapper should not track a transaction after {finish:?}"
    );
    assert!(
        !in_open_transaction(&mut obj).await,
        "no transaction should be open after {finish:?}"
    );
    assert_eq!(
        row_count(&mut obj, &table).await,
        finish.expected_rows(),
        "rows on the pooled connection after {finish:?}"
    );
    drop(obj);

    // Another session sees the row only if it was committed.
    let mut admin = direct_connection(&target).await;
    let committed: i64 = sqlx::query_scalar(AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
        .fetch_one(&mut admin)
        .await
        .expect("row count query");
    assert_eq!(
        committed,
        finish.expected_rows(),
        "rows seen by another session after {finish:?}"
    );
    (&mut admin)
        .execute(sqlx::AssertSqlSafe(format!("DROP TABLE {table}")))
        .await
        .expect("drop table");
}

#[tokio::test]
async fn external_pool_tokio_postgres_broken_connection_is_replaced() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);

    let first_pid = {
        let mut obj = pool.get().await.expect("first checkout");
        backend_pid(&mut obj).await
    };

    terminate_backend(&target, first_pid).await;

    let mut obj = pool
        .get()
        .await
        .expect("checkout after the pooled backend was terminated");
    let second_pid = backend_pid(&mut obj).await;
    assert_ne!(
        first_pid, second_pid,
        "the broken connection should have been replaced"
    );
    assert_pooled_query(&info, &mut obj).await;
}

#[tokio::test]
async fn external_pool_tokio_postgres_exhausted_pool_times_out() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let pool = AwsPostgresPoolConfig::new(tokio_conn_str(&target), tls, Arc::new(App::new()))
        .max_size(1)
        .timeouts(Timeouts {
            wait: Some(Duration::from_millis(500)),
            ..Timeouts::default()
        })
        .build()
        .expect("build pool");

    let mut held = pool.get().await.expect("first checkout");
    let result = tokio::time::timeout(Duration::from_secs(30), pool.get())
        .await
        .expect("checkout on an exhausted pool should time out, not hang");
    assert!(
        matches!(result, Err(PoolError::Timeout(TimeoutType::Wait))),
        "expected a wait timeout, got: {:?}",
        result.as_ref().err()
    );
    assert_eq!(
        pool.status().size,
        1,
        "the pool should not grow past max_size"
    );
    assert_pooled_query(&info, &mut held).await;

    drop(held);
    let mut obj = pool.get().await.expect("checkout after release");
    assert_pooled_query(&info, &mut obj).await;
}

#[tokio::test]
async fn external_pool_tokio_postgres_bad_credentials_fail_checkout() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let mut target = Target::from_env_info(&info).expect("resolve target");
    target.password = format!("{}-wrong", target.password);
    let pool = build_pool(&target, 1);

    let result = tokio::time::timeout(Duration::from_secs(60), pool.get())
        .await
        .expect("checkout with bad credentials should fail, not hang");
    assert!(
        matches!(result, Err(PoolError::Backend(_))),
        "expected PoolError::Backend, got: {:?}",
        result.err()
    );
}

#[tokio::test]
async fn external_pool_tokio_postgres_shared_app_topology() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::TokioPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 2);

    let (a, b) = tokio::join!(pool.get(), pool.get());
    let mut obj_a = a.expect("checkout a");
    let mut obj_b = b.expect("checkout b");

    assert_pooled_query(&info, &mut obj_a).await;
    assert_pooled_query(&info, &mut obj_b).await;
    assert_ne!(
        backend_pid(&mut obj_a).await,
        backend_pid(&mut obj_b).await,
        "concurrent checkouts should be distinct connections"
    );
}
