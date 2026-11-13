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

//! Live external-pool integration tests for `deadpool-aws-sqlx-mysql`.
//!
//! Exercise the `deadpool`-backed pool over `aws-sqlx-mysql` end to end against
//! a real cluster: building a pool, checking a connection out through the full
//! wrapper plugin chain, running queries on the pooled object, returning it so
//! the manager's recycle step runs, and checking out several connections from
//! the one shared `App`.
//!
//! Recycle tests identify the physical connection by `CONNECTION_ID()`, since a
//! failed recycle silently replaces the connection with a fresh one that would
//! still answer queries.
//!
//! Host/container-driven: these require `TEST_ENV_INFO_JSON` from the Java host.
//! Its absence (or a malformed value) is a HARD failure (`common::env_info()`
//! panics) because these tests only ever run under the Java host, so a missing
//! contract is always a real failure, never a skip. They RUN in the MySQL
//! integration CI cells against a real cluster.
//!
//! Deployment-aware: one body serves AURORA / RDS_MULTI_AZ_CLUSTER /
//! RDS_MULTI_AZ_INSTANCE; the harness resolves the right endpoint and query.
//!
//! Scalar width note: sqlx-mysql decodes MySQL integers as `i64`, so `SELECT 1`
//! results are read as `i64`. `CONNECTION_ID()` is `BIGINT UNSIGNED` and
//! decodes as `u64`.

mod common;

use std::sync::Arc;
use std::time::Duration;

use aws_rust_integration_tests::{
    Target, TestDriver, TestEnvironmentInfo, instance_id_sql, require_driver, sqlx_mysql_url,
};
use aws_sqlx_mysql::{App, AwsMySqlConnection};
use deadpool::managed::{PoolError, TimeoutType, Timeouts};
use deadpool_aws_sqlx_mysql::{AwsSqlxMySqlPool, AwsSqlxMySqlPoolConfig};
use rstest::rstest;
use sqlx::{Connection, Executor, MySql, MySqlConnection};

/// How long to wait for a killed session to disappear from the process list.
const KILL_TIMEOUT: Duration = Duration::from_secs(10);
const KILL_POLL: Duration = Duration::from_millis(200);

/// Run the deployment-appropriate connectivity query on a pooled connection and
/// assert it reaches a real instance. Falls back to `SELECT 1` for deployments
/// without an instance-id query (RDS_MULTI_AZ_INSTANCE).
async fn assert_pooled_query(info: &TestEnvironmentInfo, conn: &mut AwsMySqlConnection) {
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
            // MySQL integer literals decode as i64 (see module note).
            let row = sqlx::query("SELECT 1")
                .fetch_one(conn)
                .await
                .expect("SELECT 1 query");
            let value: i64 = row.get(0);
            assert_eq!(value, 1);
        }
    }
}

/// Build a pool over the deployment's default endpoint with the given size.
fn build_pool(target: &Target, max_size: usize) -> AwsSqlxMySqlPool {
    AwsSqlxMySqlPoolConfig::new(sqlx_mysql_url(target), Arc::new(App::new()))
        .max_size(max_size)
        .build()
        .expect("build pool")
}

/// The server connection ID, which identifies the physical connection.
async fn connection_id(conn: &mut AwsMySqlConnection) -> u64 {
    sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&mut *conn)
        .await
        .expect("connection id query")
}

/// Whether this session has an active InnoDB transaction.
async fn in_open_transaction(conn: &mut AwsMySqlConnection) -> bool {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.innodb_trx \
         WHERE trx_mysql_thread_id = CONNECTION_ID()",
    )
    .fetch_one(&mut *conn)
    .await
    .expect("innodb_trx query");
    count > 0
}

/// A direct, unpooled connection for setup, inspection, and cleanup from
/// outside the pool.
async fn direct_connection(target: &Target) -> MySqlConnection {
    let url = format!(
        "mysql://{}:{}@{}:{}/{}",
        target.user, target.password, target.host, target.port, target.dbname
    );
    MySqlConnection::connect(&url)
        .await
        .expect("direct admin connection")
}

/// A table name unique to this run, so parallel tests and reruns never share a
/// table.
fn unique_table() -> String {
    format!("external_pool_tx_{}", uuid::Uuid::new_v4().simple())
}

async fn row_count<'c>(conn: impl Executor<'c, Database = MySql>, table: &str) -> i64 {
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

/// Kill session `id` from a separate, unpooled connection and wait until it is
/// gone, so the pooled connection is definitely broken when it is next
/// recycled.
async fn kill_session(target: &Target, id: u64) {
    let mut admin = direct_connection(target).await;

    // `id` is a server-issued integer, so formatting it into the statement is
    // safe; KILL does not accept a bound parameter.
    admin
        .execute(format!("KILL {id}").as_str())
        .await
        .expect("KILL session");

    let deadline = tokio::time::Instant::now() + KILL_TIMEOUT;
    loop {
        let alive: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.processlist WHERE id = ?")
                .bind(id)
                .fetch_one(&mut admin)
                .await
                .expect("processlist query");
        if alive == 0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "session {id} still alive after KILL"
        );
        tokio::time::sleep(KILL_POLL).await;
    }
}

/// Building the pool and checking a connection out opens a real connection
/// through the wrapper plugin chain, and the pooled object is immediately
/// usable for queries. No profile is set, so this takes the default path.
#[tokio::test]
async fn external_pool_mysql_create_and_query() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 4);

    // The pooled `Object` derefs to `AwsMySqlConnection`, so `&mut obj` coerces
    // to the `&mut AwsMySqlConnection` the helper expects.
    let mut obj = pool.get().await.expect("checkout");
    assert_pooled_query(&info, &mut obj).await;
}

/// A connection returned to the pool is health-checked and rolled back by the
/// manager's recycle step, so a later checkout of the same physical slot hands
/// back a reusable connection. A failed recycle makes deadpool discard
/// the connection and open a new one, which would still answer queries, so the
/// test compares the server connection ID across both checkouts to prove the
/// second checkout got the same physical connection.
#[tokio::test]
async fn external_pool_mysql_recycle_reuse() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);

    let first_id = {
        let mut obj = pool.get().await.expect("first checkout");
        connection_id(&mut obj).await
    };

    let mut obj = pool.get().await.expect("second checkout");
    assert_eq!(
        first_id,
        connection_id(&mut obj).await,
        "second checkout should reuse the recycled connection"
    );
}

/// Session state set with raw SQL is owned by the application, so recycle
/// leaves user variables in place and the next borrower of the same physical
/// connection sees them.
#[tokio::test]
async fn external_pool_mysql_recycle_preserves_session_state() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);

    let first_id = {
        let mut obj = pool.get().await.expect("first checkout");
        (&mut *obj)
            .execute("SET @external_pool_kept = 1")
            .await
            .expect("SET user variable");
        connection_id(&mut obj).await
    };

    let mut obj = pool.get().await.expect("second checkout");
    assert_eq!(
        first_id,
        connection_id(&mut obj).await,
        "second checkout should reuse the recycled connection"
    );
    let kept: Option<i64> = sqlx::query_scalar("SELECT @external_pool_kept")
        .fetch_one(&mut *obj)
        .await
        .expect("user variable query");
    assert_eq!(
        kept,
        Some(1),
        "recycle should leave user variables in place"
    );
}

/// Autocommit changed with raw SQL is application-owned session state, so
/// recycle leaves it in place. The pooled object is the whole wrapper
/// connection, so the wrapper's tracked autocommit carries over with the
/// session; a transaction-sensitive statement on the second checkout confirms
/// the wrapper still treats autocommit as off.
#[tokio::test]
async fn external_pool_mysql_recycle_preserves_autocommit() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);

    let first_id = {
        let mut obj = pool.get().await.expect("first checkout");
        (&mut *obj)
            .execute("SET autocommit = 0")
            .await
            .expect("SET autocommit");
        let autocommit: i64 = sqlx::query_scalar("SELECT @@autocommit")
            .fetch_one(&mut *obj)
            .await
            .expect("autocommit query");
        assert_eq!(autocommit, 0, "autocommit should be off for this borrower");
        connection_id(&mut obj).await
    };

    let mut obj = pool.get().await.expect("second checkout");
    assert_eq!(
        first_id,
        connection_id(&mut obj).await,
        "second checkout should reuse the recycled connection"
    );
    let autocommit: i64 = sqlx::query_scalar("SELECT @@autocommit")
        .fetch_one(&mut *obj)
        .await
        .expect("autocommit query");
    assert_eq!(autocommit, 0, "recycle should leave autocommit off");

    // With autocommit off in the wrapper as well as on the server, any query
    // opens an implicit transaction the wrapper tracks.
    assert!(
        obj.in_transaction(),
        "wrapper should still track autocommit = 0 and see the implicit transaction"
    );
}

/// A transaction left open by one borrower is rolled back by recycle before the
/// next borrower sees the connection. The transaction is opened with a raw
/// statement rather than `begin()`, because sqlx's transaction guard would roll
/// back on drop by itself and leave recycle's `ROLLBACK` untested.
/// `WITH CONSISTENT SNAPSHOT` makes InnoDB register the transaction
/// immediately, so it is visible in `innodb_trx` before any table is read.
#[tokio::test]
async fn external_pool_mysql_recycle_rolls_back_open_transaction() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);

    let first_id = {
        let mut obj = pool.get().await.expect("first checkout");
        (&mut *obj)
            .execute("START TRANSACTION WITH CONSISTENT SNAPSHOT")
            .await
            .expect("START TRANSACTION");
        assert!(
            in_open_transaction(&mut obj).await,
            "transaction probe should detect the open transaction"
        );
        connection_id(&mut obj).await
    };

    let mut obj = pool.get().await.expect("second checkout");
    assert_eq!(
        first_id,
        connection_id(&mut obj).await,
        "second checkout should reuse the recycled connection"
    );
    assert!(
        !in_open_transaction(&mut obj).await,
        "recycle should roll back the open transaction"
    );
}

/// A transaction the wrapper does not track is still rolled back by recycle.
/// `SET SESSION autocommit = 0` turns autocommit off on the server without the
/// wrapper noticing, so the following INSERT opens a transaction that
/// `in_transaction()` does not report. Recycle must still roll it back:
/// otherwise the next borrower inherits the uncommitted row and its locks, and
/// its own COMMIT would commit them.
#[tokio::test]
async fn external_pool_mysql_recycle_rolls_back_untracked_transaction() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);
    let table = unique_table();

    let first_id = {
        let mut obj = pool.get().await.expect("first checkout");
        (&mut *obj)
            .execute(format!("CREATE TABLE {table} (id INT PRIMARY KEY)").as_str())
            .await
            .expect("create table");
        (&mut *obj)
            .execute("SET SESSION autocommit = 0")
            .await
            .expect("SET SESSION autocommit");
        (&mut *obj)
            .execute(format!("INSERT INTO {table} (id) VALUES (1)").as_str())
            .await
            .expect("insert");
        assert!(
            in_open_transaction(&mut obj).await,
            "the INSERT should have opened a transaction on the server"
        );
        assert!(
            !obj.in_transaction(),
            "this test needs a transaction the wrapper does not track; \
             switch to an autocommit form the tracker still misses"
        );
        connection_id(&mut obj).await
    };

    let mut obj = pool.get().await.expect("second checkout");
    assert_eq!(
        first_id,
        connection_id(&mut obj).await,
        "second checkout should reuse the recycled connection"
    );
    assert!(
        !in_open_transaction(&mut obj).await,
        "recycle should roll back the untracked transaction"
    );
    // Restore autocommit so this session holds no metadata lock that would
    // block the DROP TABLE below.
    (&mut *obj)
        .execute("SET autocommit = 1")
        .await
        .expect("restore autocommit");
    drop(obj);

    let mut admin = direct_connection(&target).await;
    assert_eq!(
        row_count(&mut admin, &table).await,
        0,
        "the uncommitted row should have been rolled back"
    );
    (&mut admin)
        .execute(format!("DROP TABLE {table}").as_str())
        .await
        .expect("drop table");
}

/// A pooled connection whose session was killed fails recycle's health check,
/// so deadpool discards it and the next checkout gets a new, working
/// connection with a different connection ID.
#[tokio::test]
async fn external_pool_mysql_broken_connection_is_replaced() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);

    let first_id = {
        let mut obj = pool.get().await.expect("first checkout");
        connection_id(&mut obj).await
    };

    kill_session(&target, first_id).await;

    let mut obj = pool
        .get()
        .await
        .expect("checkout after the pooled session was killed");
    let second_id = connection_id(&mut obj).await;
    assert_ne!(
        first_id, second_id,
        "the broken connection should have been replaced"
    );
    assert_pooled_query(&info, &mut obj).await;
}

/// With every connection checked out, `get()` waits for the configured wait
/// timeout and fails with a wait timeout instead of opening an extra
/// connection. Releasing the held connection frees the slot again.
#[tokio::test]
async fn external_pool_mysql_exhausted_pool_times_out() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = AwsSqlxMySqlPoolConfig::new(sqlx_mysql_url(&target), Arc::new(App::new()))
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
async fn external_pool_mysql_bad_credentials_fail_checkout() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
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
async fn external_pool_mysql_shared_app_topology() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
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
        connection_id(&mut obj_a).await,
        connection_id(&mut obj_b).await,
        "concurrent checkouts should be distinct connections"
    );
}

/// With no registered profile, building the pool without `profile_name` takes
/// the default-configuration arm of `create`, and checkout plus query succeed.
/// The with-profile arm requires a profile registered on the `App`, which the
/// shared harness does not provision, so only the default arm is exercised here
/// (the branch selection itself is covered structurally).
#[tokio::test]
async fn external_pool_mysql_default_profile_connects() {
    use sqlx::Row;
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 4);

    let mut obj = pool.get().await.expect("checkout");
    let row = sqlx::query("SELECT 1")
        .fetch_one(&mut *obj)
        .await
        .expect("SELECT 1 query");
    let value: i64 = row.get(0);
    assert_eq!(value, 1);
}

/// A transaction opened with `begin()` on a pooled connection behaves as it
/// would on a direct one: a commit persists the row for other sessions, and a
/// rollback or a dropped guard discards it. The next checkout reuses the same
/// physical connection with no InnoDB transaction open and none tracked by the
/// wrapper, so the pool hands out a clean connection whichever way the
/// transaction ended.
#[rstest]
#[case::commit(Finish::Commit)]
#[case::rollback(Finish::Rollback)]
#[case::drop(Finish::Drop)]
#[tokio::test]
async fn external_pool_mysql_transaction_outcome(#[case] finish: Finish) {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 1);
    let table = unique_table();

    let first_id = {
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
        connection_id(&mut obj).await
    };

    let mut obj = pool.get().await.expect("second checkout");
    assert_eq!(
        first_id,
        connection_id(&mut obj).await,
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
