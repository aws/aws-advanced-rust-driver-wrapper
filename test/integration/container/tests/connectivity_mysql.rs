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

//! MySQL basic connectivity integration tests (`aws-sqlx-mysql`).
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

use aws_rust_integration_tests::{
    DatabaseEngine, Target, TestEnvironmentInfo, instance_id_sql, sqlx_mysql_url,
};
use aws_sqlx_mysql::{App, AwsMySqlConnection};

/// Assert the environment is MySQL, or soft-skip. The MySQL CI cells only
/// provision MySQL; this guards against a misrouted PG env.
fn require_mysql(info: &TestEnvironmentInfo) -> bool {
    if info.request.engine == DatabaseEngine::Mysql {
        true
    } else {
        eprintln!(
            "[skip] engine {:?} is not MySQL; skipping MySQL connectivity test",
            info.request.engine
        );
        false
    }
}

#[tokio::test]
async fn sqlx_mysql_connectivity() {
    use sqlx::Row;
    let info = common::env_info();
    if !require_mysql(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = App::new();
    let mut conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(&target))
        .await
        .expect("sqlx-mysql connect");

    match instance_id_sql(info.request.engine, info.request.deployment) {
        Some(sql) => {
            let row = sqlx::query(sql)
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
    if !require_mysql(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = App::new();
    let mut conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(&target))
        .await
        .expect("sqlx-mysql connect");

    conn.execute("BEGIN").await.expect("raw BEGIN");
    assert!(
        conn.container().plugin_service().is_in_transaction(),
        "raw BEGIN must mark the wrapper in-transaction"
    );
    conn.execute("ROLLBACK").await.expect("raw ROLLBACK");
    assert!(
        !conn.container().plugin_service().is_in_transaction(),
        "raw ROLLBACK must clear the in-transaction flag"
    );
}

#[tokio::test]
async fn sqlx_mysql_parameterized_query() {
    use sqlx::Row;
    let info = common::env_info();
    if !require_mysql(&info) {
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
