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

//! PostgreSQL AWS Secrets Manager integration tests.
//!
//! Ports the AWS JDBC Wrapper's `AwsSecretsManager2IntegrationTest` for the two
//! Rust Postgres drivers: `aws-tokio-postgres` and `aws-sqlx-postgres`. The Rust
//! wrapper exposes a single Secrets Manager plugin (registered under
//! `awsSecretsManager`), which carries the stale-while-revalidate behavior of the
//! JDBC `AwsSecretsManagerConnectionPlugin2`.
//!
//! Each test provisions its own secret in AWS Secrets Manager (holding the test
//! database credentials), connects with **no** user/password in the URL — so only
//! the fetched credentials can authenticate — and deletes the secret afterwards.
//!
//! Requires the `SECRETS_MANAGER` and `IAM` features. IAM is required for the same
//! reason the JDBC suite requires it: it is only enabled for real RDS/Aurora, which
//! guarantees valid AWS credentials for the Secrets Manager SDK calls. Cells without
//! the features soft-skip, which libtest reports as PASSED.

mod common;

use aws_advanced_rust_driver_wrapper_core::App;
use aws_rust_integration_tests::{
    AwsSecretsManagerProps, BoxError, DatabaseEngine, SecretFixture, Target, TestEnvironmentInfo,
    assert_secrets_manager_plugin_present, rustls_config, secrets_manager_enabled,
    secrets_manager_region,
};
use aws_sqlx_postgres::AwsPgConnection;
use aws_tokio_postgres::{AwsGenericClient, connect as tokio_connect};
use sqlx::Row;
use tokio_postgres_rustls::MakeRustlsConnect;

/// Assert the environment is Postgres, or soft-skip.
fn require_pg(info: &TestEnvironmentInfo) -> bool {
    if info.request.engine == DatabaseEngine::Pg {
        true
    } else {
        eprintln!(
            "[skip] engine {:?} is not PG; skipping PG Secrets Manager test",
            info.request.engine
        );
        false
    }
}

/// The connection target, or `None` when the environment does not apply.
fn sm_setup(info: &TestEnvironmentInfo) -> Option<Target> {
    if !require_pg(info) || !secrets_manager_enabled(info) {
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

/// Open and drop a connection through `aws-tokio-postgres`.
async fn connect_tokio_pg(props: &AwsSecretsManagerProps, target: &Target) -> Result<(), BoxError> {
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = App::new();
    tokio_connect(&app, &props.tokio_conn_str(target), tls)
        .await
        .map(|_client| ())
        .map_err(Into::into)
}

/// Open a connection through `aws-tokio-postgres` and run `SELECT 1` on it.
async fn connect_and_query_tokio_pg(
    props: &AwsSecretsManagerProps,
    target: &Target,
) -> Result<(), BoxError> {
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = App::new();
    let mut client = tokio_connect(&app, &props.tokio_conn_str(target), tls).await?;
    let row = client.query_one("SELECT 1", &[]).await?;
    let value: i32 = row.get(0);
    assert_eq!(value, 1, "SELECT 1 must return 1");
    Ok(())
}

/// Open and drop a connection through `aws-sqlx-postgres`.
async fn connect_sqlx_pg(props: &AwsSecretsManagerProps, target: &Target) -> Result<(), BoxError> {
    let app = App::new();
    AwsPgConnection::connect(&app, &props.sqlx_pg_url(target))
        .await
        .map(|_conn| ())
        .map_err(Into::into)
}

/// Open a connection through `aws-sqlx-postgres` and run `SELECT 1` on it.
async fn connect_and_query_sqlx_pg(
    props: &AwsSecretsManagerProps,
    target: &Target,
) -> Result<(), BoxError> {
    let app = App::new();
    let mut conn = AwsPgConnection::connect(&app, &props.sqlx_pg_url(target)).await?;
    let row = sqlx::query("SELECT 1 AS one").fetch_one(&mut conn).await?;
    let value: i32 = row.get("one");
    assert_eq!(value, 1, "SELECT 1 must return 1");
    Ok(())
}

// ─── Case 1: fetched credentials authenticate and run a query ────────────────

#[tokio::test]
async fn tokio_postgres_secrets_manager_connects_with_fetched_credentials() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    let secret = create_db_secret(&info, &target).await;
    let props = AwsSecretsManagerProps::new(&info, secret.secret_id());

    let result = connect_and_query_tokio_pg(&props, &target).await;
    secret.delete().await;
    result.expect("connect + query with fetched credentials");
}

#[tokio::test]
async fn sqlx_postgres_secrets_manager_connects_with_fetched_credentials() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    let secret = create_db_secret(&info, &target).await;
    let props = AwsSecretsManagerProps::new(&info, secret.secret_id());

    let result = connect_and_query_sqlx_pg(&props, &target).await;
    secret.delete().await;
    result.expect("connect + query with fetched credentials");
}

// ─── Case 2: a second connection is served from the shared cache ─────────────

#[tokio::test]
async fn tokio_postgres_secrets_manager_second_connection_uses_cache() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    let secret = create_db_secret(&info, &target).await;
    let props = AwsSecretsManagerProps::new(&info, secret.secret_id());

    // First connection populates the shared credential cache (cache miss).
    let first = connect_tokio_pg(&props, &target).await;
    // Second connection should be served from the cache (cache hit) and succeed.
    let second = connect_tokio_pg(&props, &target).await;
    secret.delete().await;
    first.expect("first (cache-miss) connection");
    second.expect("second (cache-hit) connection");
}

#[tokio::test]
async fn sqlx_postgres_secrets_manager_second_connection_uses_cache() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    let secret = create_db_secret(&info, &target).await;
    let props = AwsSecretsManagerProps::new(&info, secret.secret_id());

    let first = connect_sqlx_pg(&props, &target).await;
    let second = connect_sqlx_pg(&props, &target).await;
    secret.delete().await;
    first.expect("first (cache-miss) connection");
    second.expect("second (cache-hit) connection");
}

// ─── Case 3: the secret ARN can be used directly; region parsed from the ARN ─

#[tokio::test]
async fn tokio_postgres_secrets_manager_connects_using_secret_arn() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    let secret = create_db_secret(&info, &target).await;
    // Use the ARN with no explicit region — the plugin parses the region from it.
    let props = AwsSecretsManagerProps::with_arn(secret.arn());

    let result = connect_tokio_pg(&props, &target).await;
    secret.delete().await;
    result.expect("connect using the secret ARN (region parsed from ARN)");
}

#[tokio::test]
async fn sqlx_postgres_secrets_manager_connects_using_secret_arn() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    let secret = create_db_secret(&info, &target).await;
    let props = AwsSecretsManagerProps::with_arn(secret.arn());

    let result = connect_sqlx_pg(&props, &target).await;
    secret.delete().await;
    result.expect("connect using the secret ARN (region parsed from ARN)");
}

// ─── Case 4: a non-existent secret cannot be fetched ─────────────────────────

#[tokio::test]
async fn tokio_postgres_secrets_manager_unknown_secret_fails() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    // A secret id that does not exist: the fetch must fail, not authenticate.
    let props = AwsSecretsManagerProps::new(
        &info,
        &format!("aws-rust-wrapper-it-sm-missing-{}", uuid::Uuid::new_v4()),
    );

    let error = connect_tokio_pg(&props, &target)
        .await
        .expect_err("a non-existent secret must not authenticate");
    // The plugin must be present (not a missing-feature error).
    assert_secrets_manager_plugin_present(&error);
}

#[tokio::test]
async fn sqlx_postgres_secrets_manager_unknown_secret_fails() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
    let props = AwsSecretsManagerProps::new(
        &info,
        &format!("aws-rust-wrapper-it-sm-missing-{}", uuid::Uuid::new_v4()),
    );

    let error = connect_sqlx_pg(&props, &target)
        .await
        .expect_err("a non-existent secret must not authenticate");
    assert_secrets_manager_plugin_present(&error);
}

// ─── Case 5: custom JSON keys in the secret payload ──────────────────────────

#[tokio::test]
async fn sqlx_postgres_secrets_manager_custom_json_keys() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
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

    let result = connect_sqlx_pg(&props, &target).await;
    secret.delete().await;
    result.expect("connect with custom JSON key names");
}

// ─── Case 6: a valid secret with the wrong DB credentials is rejected ────────

#[tokio::test]
async fn sqlx_postgres_secrets_manager_wrong_credentials_rejected_by_server() {
    let info = common::env_info();
    let Some(target) = sm_setup(&info) else {
        return;
    };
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

    let result = connect_sqlx_pg(&props, &target).await;
    secret.delete().await;
    let error = result.expect_err("wrong credentials must be rejected by the server");
    // The plugin ran (fetched + injected); this is a server-side auth rejection,
    // not a missing-feature error.
    assert_secrets_manager_plugin_present(&error);
}
