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

//! MySQL basic connectivity integration tests (`aws-advanced-rust-wrapper-sqlx-mysql`).
//!
//! Parity with the Postgres suite for the one Rust MySQL driver. Connects
//! through the wrapper and runs the deployment-appropriate connectivity query
//! plus a parameterized query.
//!
//! Host/container-driven: requires `TEST_ENV_INFO_JSON` from the Java host. Its
//! absence (or a malformed value) is a HARD failure — `common::env_info()`
//! panics — because these tests only ever run under the Java host, so a missing
//! contract is always a real failure, never a skip. Runs in the MySQL
//! integration CI cells against a real cluster.
//!
//! Deployment-aware: one body serves AURORA / RDS_MULTI_AZ_CLUSTER /
//! RDS_MULTI_AZ_INSTANCE — the harness resolves the right endpoint and query.
//!
//! Scalar width note: sqlx-mysql decodes MySQL integers as `i64` (matching the
//! wrapper's own `query_executor` which reads columns via `try_get::<i64>`), so
//! `SELECT 1` / `SELECT ?` results are read as `i64`.

mod common;

use aws_advanced_rust_wrapper_sqlx_mysql::{App, AwsMySqlConnection};
use aws_rust_integration_tests::{
    Target, TestDriver, instance_id_sql, require_driver, require_single_region_target,
    sqlx_mysql_url,
};

#[tokio::test]
async fn sqlx_mysql_connectivity() {
    use sqlx::Row;
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged()
        || require_single_region_target(&info).skip_logged()
    {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = App::new();
    let mut conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(&target))
        .await
        .expect("sqlx-mysql connect");

    match instance_id_sql(info.request.engine, info.request.deployment) {
        Some(sql) => {
            let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_one(&mut conn)
                .await
                .expect("instance-id query");
            // Aurora's @@aurora_server_id is a string identifier.
            let id: String = row.get(0);
            assert!(!id.is_empty(), "instance id should not be empty");
        }
        None => {
            // MySQL integer literals decode as i64 (see module note).
            let row = sqlx::query("SELECT 1")
                .fetch_one(&mut conn)
                .await
                .expect("SELECT 1 query");
            let value: i64 = row.get(0);
            assert_eq!(value, 1);
        }
    }
}

/// SQL-visibility regression check (sqlx MySQL): a raw `BEGIN` executed through the
/// wrapper must reach the plugin chain (`Execute::sql()` → `with_sql()` →
/// `ctx.current_sql()`) and mark the transaction open. This upgrades the otherwise
/// incidental coverage to an intentional assertion.
///
/// The statement-backed (`Either::Right`) path is intentionally *not* asserted for
/// MySQL: whether MySQL's prepared-statement protocol accepts transaction-control
/// statements (`BEGIN`/`COMMIT`) needs confirmation, and the backend-agnostic
/// `Execute::sql()` contract for prepared statements is already pinned by the
/// Postgres statement-backed test.
#[tokio::test]
async fn sqlx_mysql_sql_visibility_transaction_state() {
    use sqlx::Executor;
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged()
        || require_single_region_target(&info).skip_logged()
    {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = App::new();
    let mut conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(&target))
        .await
        .expect("sqlx-mysql connect");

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
}

#[tokio::test]
async fn sqlx_mysql_parameterized_query() {
    use sqlx::Row;
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged()
        || require_single_region_target(&info).skip_logged()
    {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = App::new();
    let mut conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(&target))
        .await
        .expect("sqlx-mysql connect");

    let row = sqlx::query("SELECT ?")
        .bind(42i64)
        .fetch_one(&mut conn)
        .await
        .expect("parameterized query");
    let value: i64 = row.get(0);
    assert_eq!(value, 42);
}

/// A row committed through a sqlx guard is visible to another session, and a
/// row rolled back through one is not. The guard used to be dropped before its
/// commit ran, so the commit reported success and the row was discarded.
#[tokio::test]
async fn sqlx_mysql_guard_commit_persists() {
    use sqlx::Executor;
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = App::new();
    let mut conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(&target))
        .await
        .expect("sqlx-mysql connect");
    let mut observer = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(&target))
        .await
        .expect("observer connect");
    let table = "guard_commit_persists_mysql";
    conn.execute(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
        .await
        .expect("drop table");
    conn.execute(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE {table} (id INT PRIMARY KEY)"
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
///   outside any transaction.
#[tokio::test]
async fn sqlx_mysql_guard_ended_by_raw_sql() {
    use sqlx::{Executor, Row};
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = App::new();
    let mut conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(&target))
        .await
        .expect("sqlx-mysql connect");
    conn.execute("CREATE TEMPORARY TABLE raw_end_tx (id INT PRIMARY KEY)")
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

/// A raw `BEGIN` run through the connection leaves a transaction the guard API
/// cannot nest inside, so `begin()` must refuse. MySQL commits an open
/// transaction when a new one starts, which would make the earlier work durable
/// behind the caller's back.
#[tokio::test]
async fn sqlx_mysql_begin_refuses_inside_a_raw_transaction() {
    use sqlx::{Executor, Row};

    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = App::new();
    let mut conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(&target))
        .await
        .expect("sqlx-mysql connect");
    conn.execute("CREATE TEMPORARY TABLE raw_begin_guard (id INT PRIMARY KEY)")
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

    // The refusal sent nothing, so the row is still uncommitted and the caller
    // can still roll its own transaction back.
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
