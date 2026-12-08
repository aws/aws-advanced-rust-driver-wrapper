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

//! AWS Secrets Manager integration tests, parametrized over every wrapper driver.
//!
//! AWS Secrets Manager integration tests for all three Rust drivers
//! (`aws-advanced-rust-wrapper-tokio-postgres`, `aws-advanced-rust-wrapper-sqlx-postgres`, `aws-advanced-rust-wrapper-sqlx-mysql`). The Rust wrapper
//! exposes a single Secrets Manager plugin (registered under`aws_secrets_manager`), which
//! carries stale-while-revalidate behavior.
//!
//! Each case provisions its own secret holding the test database credentials,
//! connects with **no** user/password in the URL — so only the fetched credentials
//! can authenticate — and deletes the secret afterwards. Unlike the IAM MySQL
//! suite, no `allows_cleartext_password` is needed: Secrets Manager supplies a real
//! password, so this authenticates as an ordinary password connection.
//!
//! Rather than hardcoding a driver per file, each test loops over
//! [`allowed_drivers`], which the host narrows to the drivers compatible with the
//! provisioned engine and not disabled by a `SKIP_*_DRIVER_TESTS` feature. A MySQL
//! environment therefore runs only `aws-advanced-rust-wrapper-sqlx-mysql`; a Postgres environment runs
//! `aws-advanced-rust-wrapper-tokio-postgres` and/or `aws-advanced-rust-wrapper-sqlx-postgres`.
//!
//! Requires the `SECRETS_MANAGER` and `IAM` features. IAM is required because  requires
//! it: it is only enabled for real RDS/Aurora, which guarantees valid AWS credentials
//! for the Secrets Manager SDK calls. Cells without the features soft-skip, which
//! libtest reports as PASSED.

mod common;

use aws_advanced_rust_wrapper_core::App;
use aws_advanced_rust_wrapper_sqlx_mysql::AwsMySqlConnection;
use aws_advanced_rust_wrapper_sqlx_postgres::AwsPgConnection;
use aws_advanced_rust_wrapper_tokio_postgres::{AwsGenericClient, connect as tokio_connect};
use aws_rust_integration_tests::{
    AwsSecretsManagerProps, BoxError, SecretFixture, Target, TestDriver, TestEnvironmentInfo,
    allowed_drivers, assert_secrets_manager_plugin_present, rustls_config, secrets_manager_enabled,
    secrets_manager_region,
};
use sqlx::Row;
use tokio_postgres_rustls::MakeRustlsConnect;

// ═══════════════════════════════════════════════════════════════════════════════
// Shared setup
// ═══════════════════════════════════════════════════════════════════════════════

/// The connection target, or `None` when the environment does not apply (not a
/// Secrets Manager environment). The engine gate is implicit: [`allowed_drivers`]
/// returns no drivers for an engine this build does not target, so the per-driver
/// loop simply does not run.
fn sm_setup(info: &TestEnvironmentInfo) -> Option<Target> {
    if !secrets_manager_enabled(info) {
        return None;
    }
    Some(Target::from_env_info(info).expect("resolve target"))
}

/// Create a secret holding the target's real database credentials, so the fetched
/// credentials actually authenticate against the provisioned database.
async fn create_db_secret(info: &TestEnvironmentInfo, target: &Target) -> SecretFixture {
    SecretFixture::create(
        &secrets_manager_region(info),
        &target.user,
        &target.password,
    )
    .await
    .expect("create test secret")
}

// ═══════════════════════════════════════════════════════════════════════════════
// Driver abstraction
// ═══════════════════════════════════════════════════════════════════════════════

/// Shared wrapper services for a single connection attempt. One `App` per attempt
/// is fine here — unlike the blue/green suite, these cases do not need a shared
/// status provider across connections. The cache case (Case 2) deliberately shares
/// one `SmApp` across its two connections to exercise the shared credential cache.
enum SmApp {
    TokioPostgres(
        App<aws_advanced_rust_wrapper_tokio_postgres::TokioDriverDialect<MakeRustlsConnect>>,
    ),
    SqlxPostgres(App<aws_advanced_rust_wrapper_sqlx_postgres::SqlxPgDriverDialect>),
    SqlxMysql(App<aws_advanced_rust_wrapper_sqlx_mysql::SqlxMySqlDriverDialect>),
}

impl SmApp {
    fn new(driver: TestDriver) -> Self {
        match driver {
            TestDriver::TokioPostgres => SmApp::TokioPostgres(App::new()),
            TestDriver::SqlxPostgres => SmApp::SqlxPostgres(App::new()),
            TestDriver::SqlxMysql => SmApp::SqlxMysql(App::new()),
        }
    }
}

/// Opaque client wrapper — holds the connected client for any supported driver.
enum SmClient {
    TokioPostgres(aws_advanced_rust_wrapper_tokio_postgres::AwsClient<MakeRustlsConnect>),
    SqlxPostgres(AwsPgConnection),
    SqlxMysql(AwsMySqlConnection),
}

/// Open a connection through the driver `app` was built for, selecting the matching
/// URL form. No `user`/`password` is placed in the URL: the Secrets Manager plugin
/// injects the fetched credentials.
async fn sm_connect(
    app: &SmApp,
    props: &AwsSecretsManagerProps,
    target: &Target,
) -> Result<SmClient, BoxError> {
    match app {
        SmApp::TokioPostgres(app) => {
            let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
            let client = tokio_connect(app, &props.tokio_conn_str(target), tls).await?;
            Ok(SmClient::TokioPostgres(client))
        }
        SmApp::SqlxPostgres(app) => {
            let conn = AwsPgConnection::connect(app, &props.sqlx_pg_url(target)).await?;
            Ok(SmClient::SqlxPostgres(conn))
        }
        SmApp::SqlxMysql(app) => {
            let conn = AwsMySqlConnection::connect(app, &props.sqlx_mysql_url(target)).await?;
            Ok(SmClient::SqlxMysql(conn))
        }
    }
}

/// Run `SELECT 1` on the client and assert it returns 1.
async fn sm_select_one(client: &mut SmClient) -> Result<(), BoxError> {
    match client {
        SmClient::TokioPostgres(c) => {
            let row = c.query_one("SELECT 1", &[]).await?;
            let value: i32 = row.get(0);
            assert_eq!(value, 1, "SELECT 1 must return 1");
        }
        SmClient::SqlxPostgres(c) => {
            let row = sqlx::query("SELECT 1 AS one").fetch_one(c).await?;
            let value: i32 = row.get("one");
            assert_eq!(value, 1, "SELECT 1 must return 1");
        }
        SmClient::SqlxMysql(c) => {
            let row = sqlx::query("SELECT 1 AS one").fetch_one(c).await?;
            let value: i32 = row.get("one");
            assert_eq!(value, 1, "SELECT 1 must return 1");
        }
    }
    Ok(())
}

/// Open a connection and drop it, reporting only success/failure.
async fn sm_connect_only(
    app: &SmApp,
    props: &AwsSecretsManagerProps,
    target: &Target,
) -> Result<(), BoxError> {
    sm_connect(app, props, target).await.map(|_client| ())
}

/// Open a connection and run `SELECT 1` on it.
async fn sm_connect_and_query(
    app: &SmApp,
    props: &AwsSecretsManagerProps,
    target: &Target,
) -> Result<(), BoxError> {
    let mut client = sm_connect(app, props, target).await?;
    sm_select_one(&mut client).await
}

// ═══════════════════════════════════════════════════════════════════════════════
// Cases — each written once and run for every allowed driver
// ═══════════════════════════════════════════════════════════════════════════════

// ─── Case 1: fetched credentials authenticate and run a query ────────────────

#[tokio::test]
async fn secrets_manager_connects_with_fetched_credentials() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    for driver in allowed_drivers(&info) {
        let secret = create_db_secret(&info, &target).await;
        let props = AwsSecretsManagerProps::new(&info, secret.secret_id());
        let app = SmApp::new(driver);

        let result = sm_connect_and_query(&app, &props, &target).await;
        secret.delete().await;
        result.unwrap_or_else(|e| {
            panic!("[{driver:?}] connect + query with fetched credentials: {e}")
        });
    }
}

// ─── Case 2: a second connection is served from the shared cache ─────────────

#[tokio::test]
async fn secrets_manager_second_connection_uses_cache() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    for driver in allowed_drivers(&info) {
        let secret = create_db_secret(&info, &target).await;
        let props = AwsSecretsManagerProps::new(&info, secret.secret_id());
        // One App shared across both connections, so the second is served from the
        // shared credential cache rather than re-fetching.
        let app = SmApp::new(driver);

        // First connection populates the shared credential cache (cache miss).
        let first = sm_connect_only(&app, &props, &target).await;
        // Second connection should be served from the cache (cache hit) and succeed.
        let second = sm_connect_only(&app, &props, &target).await;
        secret.delete().await;
        first.unwrap_or_else(|e| panic!("[{driver:?}] first (cache-miss) connection: {e}"));
        second.unwrap_or_else(|e| panic!("[{driver:?}] second (cache-hit) connection: {e}"));
    }
}

// ─── Case 3: the secret ARN can be used directly; region parsed from the ARN ─

#[tokio::test]
async fn secrets_manager_connects_using_secret_arn() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    for driver in allowed_drivers(&info) {
        let secret = create_db_secret(&info, &target).await;
        // Use the ARN with no explicit region — the plugin parses the region from it.
        let props = AwsSecretsManagerProps::with_arn(secret.arn());
        let app = SmApp::new(driver);

        let result = sm_connect_only(&app, &props, &target).await;
        secret.delete().await;
        result.unwrap_or_else(|e| {
            panic!("[{driver:?}] connect using the secret ARN (region parsed from ARN): {e}")
        });
    }
}

// ─── Case 4: a non-existent secret cannot be fetched ─────────────────────────

#[tokio::test]
async fn secrets_manager_unknown_secret_fails() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    for driver in allowed_drivers(&info) {
        // A secret id that does not exist: the fetch must fail, not authenticate.
        let props = AwsSecretsManagerProps::new(
            &info,
            &format!("aws-rust-wrapper-it-sm-missing-{}", uuid::Uuid::new_v4()),
        );
        let app = SmApp::new(driver);

        let error = sm_connect_only(&app, &props, &target)
            .await
            .expect_err("a non-existent secret must not authenticate");
        // The plugin must be present (not a missing-feature error).
        assert_secrets_manager_plugin_present(&error);
    }
}

// ─── Case 5: custom JSON keys in the secret payload ──────────────────────────

#[tokio::test]
async fn secrets_manager_custom_json_keys() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    for driver in allowed_drivers(&info) {
        // Provision a secret whose credentials live under non-default JSON keys.
        let body = serde_json::json!({
            "db_user": target.user,
            "db_pass": target.password,
        })
        .to_string();
        let secret = SecretFixture::create_with_body(&secrets_manager_region(&info), &body)
            .await
            .expect("create custom-key secret");

        let mut props = AwsSecretsManagerProps::new(&info, secret.secret_id());
        props.username_key = Some("db_user".to_string());
        props.password_key = Some("db_pass".to_string());
        let app = SmApp::new(driver);

        let result = sm_connect_only(&app, &props, &target).await;
        secret.delete().await;
        result.unwrap_or_else(|e| panic!("[{driver:?}] connect with custom JSON key names: {e}"));
    }
}

// ─── Case 6: a valid secret with the wrong DB credentials is rejected ────────

#[tokio::test]
async fn secrets_manager_wrong_credentials_rejected_by_server() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    for driver in allowed_drivers(&info) {
        // Well-formed secret, but the credentials are wrong for the database. The
        // plugin fetches and injects them fine; the server rejects the login. This
        // also exercises the plugin's login-failure retry path.
        let secret = SecretFixture::create(
            &secrets_manager_region(&info),
            &format!("WRONG_{}_USER", target.user),
            "wrong-password",
        )
        .await
        .expect("create wrong-credentials secret");
        let props = AwsSecretsManagerProps::new(&info, secret.secret_id());
        let app = SmApp::new(driver);

        let result = sm_connect_only(&app, &props, &target).await;
        secret.delete().await;
        let error = result.expect_err("wrong credentials must be rejected by the server");
        // The plugin ran (fetched + injected); this is a server-side auth rejection,
        // not a missing-feature error.
        assert_secrets_manager_plugin_present(&error);
    }
}
