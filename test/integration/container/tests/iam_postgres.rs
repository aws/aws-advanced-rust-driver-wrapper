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

//! PostgreSQL IAM authentication integration tests.
//!
//! Ports the AWS JDBC Wrapper's `AwsIamIntegrationTest` for the two Rust Postgres
//! drivers: `aws-tokio-postgres` and `aws-sqlx-postgres`.
//!
//! Requires the `IAM` feature, which the Java host provides by enabling IAM database
//! authentication on the cluster and granting `rds_iam` to a dedicated user. Cells
//! without it soft-skip — and libtest reports a soft-skip as PASSED.
//!
//! Cases not ported, with the reason each is inapplicable here: the
//! `jdbc:aws-wrapper:` protocol prefix (no Rust equivalent); user-in-URL versus the
//! `Properties` bag (Rust has one connection string); `AwsWrapperDataSource`
//! property preservation (no datasource, no pool); topology-monitor plugin
//! inheritance (no public API selects a configuration profile — `wrapperProfileName`
//! is declared but unread); and the two-token-generator equivalence (Rust has one
//! generator, `core/src/plugins/iam/iam_token_utility.rs`).

mod common;

use aws_advanced_rust_driver_wrapper_core::App;
use aws_rust_integration_tests::{
    AwsIamProps, BoxError, DatabaseEngine, Target, TestEnvironmentInfo, assert_rejected_by_server,
    assert_rejected_for_missing_username, host_to_ip, iam_enabled, iam_username, rustls_config,
};
use aws_sqlx_postgres::AwsPgConnection;
use aws_tokio_postgres::connect as tokio_connect;
use tokio_postgres_rustls::MakeRustlsConnect;

/// Placeholder password for the cases where IAM supplies the real credential. Java
/// passes `"<anything>"`; a URL-safe literal keeps the URL builders free of
/// percent-encoding noise.
const ANY_PASSWORD: &str = "anypassword";

/// Assert the environment is Postgres, or soft-skip.
fn require_pg(info: &TestEnvironmentInfo) -> bool {
    if info.request.engine == DatabaseEngine::Pg {
        true
    } else {
        eprintln!(
            "[skip] engine {:?} is not PG; skipping PG IAM test",
            info.request.engine
        );
        false
    }
}

/// Everything an IAM case needs, or `None` when the environment does not apply.
fn iam_setup(info: &TestEnvironmentInfo) -> Option<Target> {
    if !require_pg(info) || !iam_enabled(info) {
        return None;
    }
    Some(Target::from_env_info(info).expect("resolve target"))
}

/// Open and drop an IAM connection through `aws-tokio-postgres`.
async fn connect_tokio_pg(props: &AwsIamProps, target: &Target) -> Result<(), BoxError> {
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = App::new();
    tokio_connect(&app, &props.tokio_conn_str(target), tls)
        .await
        .map(|_client| ())
        .map_err(Into::into)
}

/// Open and drop an IAM connection through `aws-sqlx-postgres`.
async fn connect_sqlx_pg(props: &AwsIamProps, target: &Target) -> Result<(), BoxError> {
    let app = App::new();
    AwsPgConnection::connect(&app, &props.sqlx_pg_url(target))
        .await
        .map(|_conn| ())
        .map_err(Into::into)
}

/// Attempt to connect using the wrong database username.
#[tokio::test]
async fn tokio_postgres_iam_wrong_database_username() {
    let info = common::env_info();
    let Some(target) = iam_setup(&info) else {
        return;
    };
    let props = AwsIamProps::new(
        &info,
        &format!("WRONG_{}_USER", info.database_info.username),
        &info.database_info.password,
    );

    let error = connect_tokio_pg(&props, &target)
        .await
        .expect_err("a wrong username must not authenticate");
    assert_rejected_by_server(&error);
}

/// Attempt to connect using the wrong database username.
#[tokio::test]
async fn sqlx_postgres_iam_wrong_database_username() {
    let info = common::env_info();
    let Some(target) = iam_setup(&info) else {
        return;
    };
    let props = AwsIamProps::new(
        &info,
        &format!("WRONG_{}_USER", info.database_info.username),
        &info.database_info.password,
    );

    let error = connect_sqlx_pg(&props, &target)
        .await
        .expect_err("a wrong username must not authenticate");
    assert_rejected_by_server(&error);
}

/// Attempt to connect without specifying a database username.
#[tokio::test]
async fn tokio_postgres_iam_no_database_username() {
    let info = common::env_info();
    let Some(target) = iam_setup(&info) else {
        return;
    };
    let props = AwsIamProps::new(&info, "", &info.database_info.password);

    let error = connect_tokio_pg(&props, &target)
        .await
        .expect_err("an empty username must not authenticate");
    assert_rejected_for_missing_username(&error);
}

/// Attempt to connect without specifying a database username.
#[tokio::test]
async fn sqlx_postgres_iam_no_database_username() {
    let info = common::env_info();
    let Some(target) = iam_setup(&info) else {
        return;
    };
    let props = AwsIamProps::new(&info, "", &info.database_info.password);

    let error = connect_sqlx_pg(&props, &target)
        .await
        .expect_err("an empty username must not authenticate");
    assert_rejected_for_missing_username(&error);
}

/// Attempt to connect using an IP address instead of a hostname.
///
/// `aws-tokio-postgres` has no counterpart: it verifies the server name against the
/// RDS certificate, which carries no IP SAN. sqlx's `sslmode=require` encrypts
/// without verifying the name, the same split `connectivity_proxied.rs` documents.
#[tokio::test]
async fn sqlx_postgres_iam_using_ip_address() {
    let info = common::env_info();
    let Some(mut target) = iam_setup(&info) else {
        return;
    };
    let instance = info
        .database_info
        .instances
        .first()
        .expect("instance endpoint");
    target.host = host_to_ip(&instance.host);
    target.port = instance.port;

    let mut props = AwsIamProps::new(&info, &iam_username(&info), ANY_PASSWORD);
    // The token must be signed for the hostname, not the IP it resolved to.
    props.iam_host = Some(instance.host.clone());

    connect_sqlx_pg(&props, &target)
        .await
        .expect("IAM authentication over an IP address");
}

/// Attempt to connect using valid database username/password & valid Amazon RDS hostname.
#[tokio::test]
async fn tokio_postgres_iam_valid_connection_properties() {
    let info = common::env_info();
    let Some(target) = iam_setup(&info) else {
        return;
    };
    let props = AwsIamProps::new(&info, &iam_username(&info), ANY_PASSWORD);

    connect_tokio_pg(&props, &target)
        .await
        .expect("IAM authentication with valid properties");
}

/// Attempt to connect using valid database username/password & valid Amazon RDS hostname.
#[tokio::test]
async fn sqlx_postgres_iam_valid_connection_properties() {
    let info = common::env_info();
    let Some(target) = iam_setup(&info) else {
        return;
    };
    let props = AwsIamProps::new(&info, &iam_username(&info), ANY_PASSWORD);

    connect_sqlx_pg(&props, &target)
        .await
        .expect("IAM authentication with valid properties");
}

/// Attempt to connect using valid database username, valid Amazon RDS hostname, but
/// no password. The strongest case here: nothing but the IAM token can authenticate it.
#[tokio::test]
async fn tokio_postgres_iam_valid_connection_properties_no_password() {
    let info = common::env_info();
    let Some(target) = iam_setup(&info) else {
        return;
    };
    let props = AwsIamProps::new(&info, &iam_username(&info), "");

    connect_tokio_pg(&props, &target)
        .await
        .expect("IAM authentication with no password supplied");
}

/// Attempt to connect using valid database username, valid Amazon RDS hostname, but
/// no password.
#[tokio::test]
async fn sqlx_postgres_iam_valid_connection_properties_no_password() {
    let info = common::env_info();
    let Some(target) = iam_setup(&info) else {
        return;
    };
    let props = AwsIamProps::new(&info, &iam_username(&info), "");

    connect_sqlx_pg(&props, &target)
        .await
        .expect("IAM authentication with no password supplied");
}
