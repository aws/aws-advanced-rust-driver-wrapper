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

//! Live external-pool integration tests for `aws-advanced-rust-wrapper-deadpool-sqlx-mysql`.
//!
//! Recycle tests compare `CONNECTION_ID()` across checkouts, because a failed
//! recycle silently replaces the connection with a new one that still answers
//! queries. sqlx-mysql decodes integer literals as `i64` and `CONNECTION_ID()`
//! (`BIGINT UNSIGNED`) as `u64`.

mod common;

use std::sync::Arc;
use std::time::Duration;

use aws_advanced_rust_wrapper_deadpool_sqlx_mysql::{AwsSqlxMySqlPool, AwsSqlxMySqlPoolConfig};
use aws_advanced_rust_wrapper_sqlx_mysql::{App, AwsMySqlConnection};
use aws_rust_integration_tests::{
    Target, TestDriver, TestEnvironmentInfo, instance_id_sql, require_driver, sqlx_mysql_url,
};
use deadpool::managed::{PoolError, TimeoutType, Timeouts};
use rstest::rstest;
use sqlx::AssertSqlSafe;
use sqlx::{Connection, Executor, MySql, MySqlConnection};

const KILL_TIMEOUT: Duration = Duration::from_secs(10);
const KILL_POLL: Duration = Duration::from_millis(200);

/// Query the instance id, or `SELECT 1` on deployments without one.
async fn assert_pooled_query(info: &TestEnvironmentInfo, conn: &mut AwsMySqlConnection) {
    use sqlx::Row;
    match instance_id_sql(info.request.engine, info.request.deployment) {
        Some(sql) => {
            let row = sqlx::query(sqlx::AssertSqlSafe(sql))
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
            let value: i64 = row.get(0);
            assert_eq!(value, 1);
        }
    }
}

fn build_pool(target: &Target, max_size: usize) -> AwsSqlxMySqlPool {
    AwsSqlxMySqlPoolConfig::new(sqlx_mysql_url(target), Arc::new(App::new()))
        .max_size(max_size)
        .build()
        .expect("build pool")
}

async fn connection_id(conn: &mut AwsMySqlConnection) -> u64 {
    sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&mut *conn)
        .await
        .expect("connection id query")
}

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

/// An unpooled connection for setup and cleanup.
async fn direct_connection(target: &Target) -> MySqlConnection {
    let url = format!(
        "mysql://{}:{}@{}:{}/{}",
        target.user, target.password, target.host, target.port, target.dbname
    );
    MySqlConnection::connect(&url)
        .await
        .expect("direct admin connection")
}

/// Unique per run, so parallel tests and reruns never share a table.
fn unique_table() -> String {
    format!("external_pool_tx_{}", uuid::Uuid::new_v4().simple())
}

async fn row_count<'c>(conn: impl Executor<'c, Database = MySql>, table: &str) -> i64 {
    sqlx::query_scalar(AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
        .fetch_one(conn)
        .await
        .expect("row count query")
}

/// How a test ends the transaction it opens on a pooled connection.
#[derive(Debug, Clone, Copy)]
enum Finish {
    Rollback,
    /// Drop the transaction guard without committing.
    Drop,
}

impl Finish {
    fn expected_rows(self) -> i64 {
        match self {
            Finish::Rollback | Finish::Drop => 0,
        }
    }
}

/// Kill session `id` and wait until it is gone.
async fn kill_session(target: &Target, id: u64) {
    let mut admin = direct_connection(target).await;

    // KILL takes no bound parameter; `id` is a server-issued integer.
    admin
        .execute(sqlx::AssertSqlSafe(format!("KILL {id}")))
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

#[tokio::test]
async fn external_pool_mysql_create_and_query() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let pool = build_pool(&target, 4);

    let mut obj = pool.get().await.expect("checkout");
    assert_pooled_query(&info, &mut obj).await;
}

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

/// The wrapper's tracked autocommit lives on the pooled connection, so it stays
/// in sync with the server across checkouts.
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

    // With autocommit off, the query above opened an implicit transaction.
    assert!(
        obj.in_transaction(),
        "wrapper should still track autocommit = 0 and see the implicit transaction"
    );
}

/// Uses a raw statement rather than `begin()`: sqlx's guard rolls back on drop
/// by itself, which would leave recycle's `ROLLBACK` untested.
/// `WITH CONSISTENT SNAPSHOT` makes the transaction appear in `innodb_trx`
/// before any table is read.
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

/// `SET SESSION autocommit = 0` is not tracked, so the following INSERT opens a
/// transaction `in_transaction()` misses. Recycle must still roll it back, or
/// the next borrower inherits the uncommitted row and its locks.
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
            .execute(sqlx::AssertSqlSafe(format!(
                "CREATE TABLE {table} (id INT PRIMARY KEY)"
            )))
            .await
            .expect("create table");
        (&mut *obj)
            .execute("SET SESSION autocommit = 0")
            .await
            .expect("SET SESSION autocommit");
        (&mut *obj)
            .execute(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {table} (id) VALUES (1)"
            )))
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
        .execute(sqlx::AssertSqlSafe(format!("DROP TABLE {table}")))
        .await
        .expect("drop table");
}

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

/// The harness registers no profiles, so only the default arm of `create` runs.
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

/// After a rollback or a dropped guard, the next checkout reuses the connection
/// with no transaction open or tracked, and the row is gone.
#[rstest]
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
            .execute(sqlx::AssertSqlSafe(format!(
                "CREATE TABLE {table} (id INT PRIMARY KEY)"
            )))
            .await
            .expect("create table");

        let mut tx = obj.begin().await.expect("begin");
        (&mut tx)
            .execute(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {table} (id) VALUES (1)"
            )))
            .await
            .expect("insert");
        match finish {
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

    // Another session does not see the discarded row.
    let mut admin = direct_connection(&target).await;
    assert_eq!(
        row_count(&mut admin, &table).await,
        finish.expected_rows(),
        "rows seen by another session after {finish:?}"
    );
    (&mut admin)
        .execute(sqlx::AssertSqlSafe(format!("DROP TABLE {table}")))
        .await
        .expect("drop table");
}
