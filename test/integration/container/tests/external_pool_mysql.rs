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
//! Host/container-driven: these require `TEST_ENV_INFO_JSON` from the Java host.
//! Its absence (or a malformed value) is a HARD failure — `common::env_info()`
//! panics — because these tests only ever run under the Java host, so a missing
//! contract is always a real failure, never a skip. They RUN in the MySQL
//! integration CI cells against a real cluster.
//!
//! Deployment-aware: one body serves AURORA / RDS_MULTI_AZ_CLUSTER /
//! RDS_MULTI_AZ_INSTANCE — the harness resolves the right endpoint and query.
//!
//! Scalar width note: sqlx-mysql decodes MySQL integers as `i64`, so `SELECT 1`
//! results are read as `i64`.

mod common;

use std::sync::Arc;

use aws_rust_integration_tests::{
    Target, TestDriver, TestEnvironmentInfo, instance_id_sql, require_driver, sqlx_mysql_url,
};
use aws_sqlx_mysql::{App, AwsMySqlConnection};
use deadpool_aws_sqlx_mysql::AwsSqlxMySqlPoolConfig;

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

    let app = Arc::new(App::new());
    let pool = AwsSqlxMySqlPoolConfig::new(sqlx_mysql_url(&target), app)
        .max_size(4)
        .build()
        .expect("build pool");

    // The pooled `Object` derefs to `AwsMySqlConnection`, so `&mut obj` coerces
    // to the `&mut AwsMySqlConnection` the helper expects.
    let mut obj = pool.get().await.expect("checkout");
    assert_pooled_query(&info, &mut obj).await;
}

/// A connection returned to the pool is health-checked and session-reset by the
/// manager's recycle step, so a later checkout of the same physical slot hands
/// back a clean, reusable connection. With `max_size(1)` the second checkout
/// must reuse the single recycled connection.
#[tokio::test]
async fn external_pool_mysql_recycle_reuse() {
    use sqlx::Row;
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");

    let app = Arc::new(App::new());
    let pool = AwsSqlxMySqlPoolConfig::new(sqlx_mysql_url(&target), app)
        .max_size(1)
        .build()
        .expect("build pool");

    // First checkout: use the connection, then drop it so it returns to the
    // pool and recycle (health check + session reset) runs.
    {
        let mut obj = pool.get().await.expect("first checkout");
        let row = sqlx::query("SELECT 1")
            .fetch_one(&mut *obj)
            .await
            .expect("first query");
        let value: i64 = row.get(0);
        assert_eq!(value, 1);
    }

    // Second checkout: the single slot forces reuse of the recycled connection.
    // A successful query proves recycle made it reusable.
    let mut obj = pool.get().await.expect("second checkout");
    let row = sqlx::query("SELECT 1")
        .fetch_one(&mut *obj)
        .await
        .expect("query after recycle");
    let value: i64 = row.get(0);
    assert_eq!(value, 1);
}

/// Every connection the pool opens borrows the one shared `App` passed to the
/// builder. The single shared `App` is guaranteed by construction; this checks
/// out two connections concurrently and queries both to exercise that shared
/// topology end to end.
#[tokio::test]
async fn external_pool_mysql_shared_app_topology() {
    let info = common::env_info();
    if require_driver(&info, TestDriver::SqlxMysql).skip_logged() {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");

    let app = Arc::new(App::new());
    let pool = AwsSqlxMySqlPoolConfig::new(sqlx_mysql_url(&target), app)
        .max_size(2)
        .build()
        .expect("build pool");

    let (a, b) = tokio::join!(pool.get(), pool.get());
    let mut obj_a = a.expect("checkout a");
    let mut obj_b = b.expect("checkout b");

    assert_pooled_query(&info, &mut obj_a).await;
    assert_pooled_query(&info, &mut obj_b).await;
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

    let app = Arc::new(App::new());
    let pool = AwsSqlxMySqlPoolConfig::new(sqlx_mysql_url(&target), app)
        .max_size(4)
        .build()
        .expect("build pool");

    let mut obj = pool.get().await.expect("checkout");
    let row = sqlx::query("SELECT 1")
        .fetch_one(&mut *obj)
        .await
        .expect("SELECT 1 query");
    let value: i64 = row.get(0);
    assert_eq!(value, 1);
}
