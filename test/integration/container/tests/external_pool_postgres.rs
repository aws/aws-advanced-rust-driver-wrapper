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

//! Live external-pool integration tests for `deadpool-aws-sqlx-postgres`.
//!
//! Exercise the `deadpool`-backed pool over `aws-sqlx-postgres` end to end
//! against a real cluster: building a pool, checking a connection out through
//! the full wrapper plugin chain, running queries on the pooled object,
//! returning it so the manager's recycle step runs, and checking out several
//! connections from the one shared `App`.
//!
//! Recycle tests identify the physical connection by `pg_backend_pid()`, since a
//! failed recycle silently replaces the connection with a fresh one that would
//! still answer queries.
//!
//! Host/container-driven: these require `TEST_ENV_INFO_JSON` from the Java host.
//! Its absence (or a malformed value) is a HARD failure (`common::env_info()`
//! panics) because these tests only ever run under the Java host, so a missing
//! contract is always a real failure, never a skip. They RUN in the PG
//! integration CI cells against a real cluster.
//!
//! Deployment-aware: one body serves AURORA / RDS_MULTI_AZ_CLUSTER /
//! RDS_MULTI_AZ_INSTANCE; the harness resolves the right endpoint and query.

mod common;

use std::sync::Arc;
use std::time::Duration;

use aws_rust_integration_tests::{
    Target, TestDriver, TestEnvironmentInfo, instance_id_sql, require_driver, sqlx_pg_url,
};
use aws_sqlx_postgres::{App, AwsPgConnection};
use deadpool::managed::{PoolError, TimeoutType, Timeouts};
use deadpool_aws_sqlx_postgres::{AwsSqlxPgPool, AwsSqlxPgPoolConfig};
use rstest::rstest;
use sqlx::{Connection, Executor, PgConnection, Postgres};

/// How long to wait for a terminated backend to disappear from
/// `pg_stat_activity`.
const TERMINATE_TIMEOUT: Duration = Duration::from_secs(10);
const TERMINATE_POLL: Duration = Duration::from_millis(200);

/// Run the deployment-appropriate connectivity query on a pooled connection and
/// assert it reaches a real instance. Falls back to `SELECT 1` for deployments
/// without an instance-id query (RDS_MULTI_AZ_INSTANCE).
async fn assert_pooled_query(info: &TestEnvironmentInfo, conn: &mut AwsPgConnection) {
    use sqlx::Row;
    match instance_id_sql(info.request.engine, info.request.deployment) {
        Some(sql) => {
            let row = sqlx::query(sql)
                .fetch_one(conn)
                .await
                .expect("instance-id query");
            let id: String = row.get(0);
            assert!(!id.is_empty(), "instance id should not be empty");
        }
        None => {
            let row = sqlx::query("SELECT 1")
                .fetch_one(conn)
                .await
                .expect("SELECT 1 query");
            let value: i32 = row.get(0);
            assert_eq!(value, 1);
        }
    }
}

/// Build a pool over the deployment's default endpoint with the given size.
fn build_pool(target: &Target, max_size: usize) -> AwsSqlxPgPool {
    AwsSqlxPgPoolConfig::new(sqlx_pg_url(target), Arc::new(App::new()))
        .max_size(max_size)
        .build()
        .expect("build pool")
}

/// The server backend PID, which identifies the physical connection.
async fn backend_pid(conn: &mut AwsPgConnection) -> i32 {
    sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *conn)
        .await
        .expect("backend pid query")
}

/// Whether the session is inside an explicit transaction. `now()` is fixed for
/// the life of a transaction, so two reads separated by a pause are equal
/// inside one and differ when each statement runs in its own implicit
/// transaction.
async fn in_open_transaction(conn: &mut AwsPgConnection) -> bool {
    async fn read_now(conn: &mut AwsPgConnection) -> String {
        sqlx::query_scalar("SELECT now()::text")
            .fetch_one(&mut *conn)
            .await
            .expect("now() query")
    }
    let before = read_now(conn).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    before == read_now(conn).await
}

async fn application_name(conn: &mut AwsPgConnection) -> String {
    sqlx::query_scalar("SELECT current_setting('application_name')")
        .fetch_one(&mut *conn)
        .await
        .expect("application_name query")
}

/// A direct, unpooled connection for setup, inspection, and cleanup from
/// outside the pool.
async fn direct_connection(target: &Target) -> PgConnection {
    let url = format!(
        "postgres://{}:{}@{}:{}/{}?sslmode=require",
        target.user, target.password, target.host, target.port, target.dbname
    );
    PgConnection::connect(&url)
        .await
        .expect("direct admin connection")
}

/// A table name unique to this run, so parallel tests and reruns never share a
/// table.
fn unique_table() -> String {
    format!("external_pool_tx_{}", uuid::Uuid::new_v4().simple())
}

async fn row_count<'c>(conn: impl Executor<'c, Database = Postgres>, table: &str) -> i64 {
    sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
        .fetch_one(conn)
        .await
        .expect("row count query")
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
    /// Rows left in the table once the transaction that inserted one has ended.
    fn expected_rows(self) -> i64 {
        match self {
            Finish::Commit => 1,
            Finish::Rollback | Finish::Drop => 0,
        }
    }
}

/// Terminate backend `pid` from a separate, unpooled connection and wait until
/// it is gone, so the pooled connection is definitely broken when it is next
/// recycled.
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

/// Building the pool and checking a connection out opens a real connection
/// through the wrapper plugin chain, and the pooled object is immediately
/// usable for queries. No profile is set, so this takes the default path.
#[tokio::test]
async fn external_pool_postgres_create_and_query() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 4);

    // The pooled `Object` derefs to `AwsPgConnection`, so `&mut obj` coerces to
    // the `&mut AwsPgConnection` the helper expects.
    let mut obj = pool.get().await.expect("checkout");
    assert_pooled_query(&info, &mut obj).await;
}

/// A connection returned to the pool is health-checked and rolled back by the
/// manager's recycle step, so a later checkout of the same physical slot hands
/// back a reusable connection. A failed recycle makes deadpool discard
/// the connection and open a new one, which would still answer queries, so the
/// test compares the server backend PID across both checkouts to prove the
/// second checkout got the same physical connection.
#[tokio::test]
async fn external_pool_postgres_recycle_reuse() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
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

/// Session settings changed with raw SQL are owned by the application, so
/// recycle leaves them in place and the next borrower of the same physical
/// connection sees them.
#[tokio::test]
async fn external_pool_postgres_recycle_preserves_session_settings() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);

    let first_pid = {
        let mut obj = pool.get().await.expect("first checkout");
        (&mut *obj)
            .execute("SET application_name = 'external_pool_kept'")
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

/// A transaction left open by one borrower is rolled back by recycle before the
/// next borrower sees the connection. The transaction is opened with a raw
/// `BEGIN` rather than `begin()`, because sqlx's transaction guard would roll
/// back on drop by itself and leave recycle's `ROLLBACK` untested.
#[tokio::test]
async fn external_pool_postgres_recycle_rolls_back_open_transaction() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);

    let first_pid = {
        let mut obj = pool.get().await.expect("first checkout");
        (&mut *obj).execute("BEGIN").await.expect("BEGIN");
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

/// A pooled connection whose backend was killed fails recycle's health check,
/// so deadpool discards it and the next checkout gets a new, working
/// connection with a different backend PID.
#[tokio::test]
async fn external_pool_postgres_broken_connection_is_replaced() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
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

/// With every connection checked out, `get()` waits for the configured wait
/// timeout and fails with a wait timeout instead of opening an extra
/// connection. Releasing the held connection frees the slot again.
#[tokio::test]
async fn external_pool_postgres_exhausted_pool_times_out() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = AwsSqlxPgPoolConfig::new(sqlx_pg_url(&target), Arc::new(App::new()))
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
        result.err()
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

/// Wrong credentials surface from `get()` as `PoolError::Backend` carrying the
/// wrapper's connect error, and the checkout fails rather than hanging.
#[tokio::test]
async fn external_pool_postgres_bad_credentials_fail_checkout() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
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

/// Every connection the pool opens borrows the one shared `App` passed to the
/// builder. The single shared `App` is guaranteed by construction; this checks
/// out two connections concurrently, queries both to exercise that shared
/// topology end to end, and asserts they are distinct physical connections.
#[tokio::test]
async fn external_pool_postgres_shared_app_topology() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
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

/// With no registered profile, building the pool without `profile_name` takes
/// the default-configuration arm of `create`, and checkout plus query succeed.
/// The with-profile arm requires a profile registered on the `App`, which the
/// shared harness does not provision, so only the default arm is exercised here
/// (the branch selection itself is covered structurally).
#[tokio::test]
async fn external_pool_postgres_default_profile_connects() {
    use sqlx::Row;
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 4);

    let mut obj = pool.get().await.expect("checkout");
    let row = sqlx::query("SELECT 1")
        .fetch_one(&mut *obj)
        .await
        .expect("SELECT 1 query");
    let value: i32 = row.get(0);
    assert_eq!(value, 1);
}

/// A transaction opened with `begin()` on a pooled connection behaves as it
/// would on a direct one: a commit persists the row for other sessions, and a
/// rollback or a dropped guard discards it. The next checkout reuses the same
/// physical connection with no transaction open and none tracked by the
/// wrapper, so the pool hands out a clean connection whichever way the
/// transaction ended.
#[rstest]
#[case::commit(Finish::Commit)]
#[case::rollback(Finish::Rollback)]
#[case::drop(Finish::Drop)]
#[tokio::test]
async fn external_pool_postgres_transaction_outcome(#[case] finish: Finish) {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxPostgres).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);
    let table = unique_table();

    let first_pid = {
        let mut obj = pool.get().await.expect("first checkout");
        (&mut *obj)
            .execute(format!("CREATE TABLE {table} (id INT PRIMARY KEY)").as_str())
            .await
            .expect("create table");

        let mut tx = obj.begin().await.expect("begin");
        (&mut tx)
            .execute(format!("INSERT INTO {table} (id) VALUES (1)").as_str())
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
        row_count(&mut *obj, &table).await,
        finish.expected_rows(),
        "rows on the pooled connection after {finish:?}"
    );
    drop(obj);

    // Another session sees the row only if it was committed.
    let mut admin = direct_connection(&target).await;
    assert_eq!(
        row_count(&mut admin, &table).await,
        finish.expected_rows(),
        "rows seen by another session after {finish:?}"
    );
    (&mut admin)
        .execute(format!("DROP TABLE {table}").as_str())
        .await
        .expect("drop table");
}
