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
//! Ports the plain-connectivity cases from the .NET wrapper's
//! `BasicConnectivityTests.cs` for the two Rust Postgres drivers:
//! `aws-tokio-postgres` and `aws-sqlx-postgres`. Each connects through the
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

use aws_rust_integration_tests::{
    DatabaseEngine, Target, TestEnvironmentInfo, instance_id_sql, rustls_config, sqlx_pg_url,
    tokio_conn_str,
};
use aws_sqlx_postgres::AwsPgConnection;
use aws_tokio_postgres::{App, AwsGenericClient, connect};
use tokio_postgres_rustls::MakeRustlsConnect;

/// Assert the environment is Postgres, or soft-skip. The PG CI cells only
/// provision PG, so this is belt-and-suspenders against a misrouted MySQL env.
fn require_pg(info: &TestEnvironmentInfo) -> bool {
    if info.request.engine == DatabaseEngine::Pg {
        true
    } else {
        eprintln!(
            "[skip] engine {:?} is not PG; skipping PG connectivity test",
            info.request.engine
        );
        false
    }
}

/// Run the deployment-appropriate connectivity query on a tokio connection and
/// assert it identifies a real instance. Falls back to `SELECT 1` for
/// deployments without an instance-id query (RDS_MULTI_AZ_INSTANCE).
async fn assert_tokio_connectivity(info: &TestEnvironmentInfo, target: &Target) {
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = App::new();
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
    let app = App::new();
    let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url(target))
        .await
        .expect("sqlx-postgres connect");

    match instance_id_sql(info.request.engine, info.request.deployment) {
        Some(sql) => {
            let row = sqlx::query(sql)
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
    if !require_pg(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    assert_tokio_connectivity(&info, &target).await;
}

#[tokio::test]
async fn sqlx_postgres_connectivity() {
    let info = common::env_info();
    if !require_pg(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    assert_sqlx_connectivity(&info, &target).await;
}

/// Parameterized query via tokio-postgres
#[tokio::test]
async fn tokio_postgres_parameterized_query() {
    let info = common::env_info();
    if !require_pg(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = App::new();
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

/// Parameterized query via sqlx-postgres.
#[tokio::test]
async fn sqlx_postgres_parameterized_query() {
    use sqlx::Row;
    let info = common::env_info();
    if !require_pg(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("resolve target");
    let app = App::new();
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
