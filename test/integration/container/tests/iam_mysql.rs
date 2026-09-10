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

//! MySQL IAM authentication integration tests (`aws-sqlx-mysql`).
//!
//! Parity with the Postgres IAM suite for the one Rust MySQL driver. The Java host
//! creates the IAM user with `IDENTIFIED WITH AWSAuthenticationPlugin`, so RDS
//! answers with an auth switch to `mysql_clear_password` — hence
//! `allowsCleartextPassword` in the URL the harness builds. (The Java suite disables
//! all IAM tests for MariaDB, which cannot be made to use cleartext at all.)
//!
//! Requires the `IAM` feature; cells without it soft-skip, which libtest reports as
//! PASSED. See `iam_postgres.rs` for the cases that were not ported and why.

mod common;

use aws_advanced_rust_driver_wrapper_core::App;
use aws_rust_integration_tests::{
    AwsIamProps, BoxError, DatabaseEngine, Target, TestEnvironmentInfo, assert_rejected_by_server,
    assert_rejected_for_missing_username, host_to_ip, iam_enabled, iam_username,
};
use aws_sqlx_mysql::AwsMySqlConnection;

/// Placeholder password for the cases where IAM supplies the real credential.
const ANY_PASSWORD: &str = "anypassword";

/// Assert the environment is MySQL, or soft-skip.
fn require_mysql(info: &TestEnvironmentInfo) -> bool {
    if info.request.engine == DatabaseEngine::Mysql {
        true
    } else {
        eprintln!(
            "[skip] engine {:?} is not MySQL; skipping MySQL IAM test",
            info.request.engine
        );
        false
    }
}

/// Everything an IAM case needs, or `None` when the environment does not apply.
fn iam_setup(info: &TestEnvironmentInfo) -> Option<Target> {
    if !require_mysql(info) || !iam_enabled(info) {
        return None;
    }
    Some(Target::from_env_info(info).expect("resolve target"))
}

/// Open and drop an IAM connection through `aws-sqlx-mysql`.
async fn connect_sqlx_mysql(props: &AwsIamProps, target: &Target) -> Result<(), BoxError> {
    let app = App::new();
    AwsMySqlConnection::connect(&app, &props.sqlx_mysql_url(target))
        .await
        .map(|_conn| ())
        .map_err(Into::into)
}

/// Attempt to connect using the wrong database username.
#[tokio::test]
async fn sqlx_mysql_iam_wrong_database_username() {
    let info = common::env_info();
    let Some(target) = iam_setup(&info) else {
        return;
    };
    let props = AwsIamProps::new(
        &info,
        &format!("WRONG_{}_USER", info.database_info.username),
        &info.database_info.password,
    );

    let error = connect_sqlx_mysql(&props, &target)
        .await
        .expect_err("a wrong username must not authenticate");
    assert_rejected_by_server(&error);
}

/// Attempt to connect without specifying a database username.
#[tokio::test]
async fn sqlx_mysql_iam_no_database_username() {
    let info = common::env_info();
    let Some(target) = iam_setup(&info) else {
        return;
    };
    let props = AwsIamProps::new(&info, "", &info.database_info.password);

    let error = connect_sqlx_mysql(&props, &target)
        .await
        .expect_err("an empty username must not authenticate");
    assert_rejected_for_missing_username(&error);
}

/// Attempt to connect using an IP address instead of a hostname.
#[tokio::test]
async fn sqlx_mysql_iam_using_ip_address() {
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

    connect_sqlx_mysql(&props, &target)
        .await
        .expect("IAM authentication over an IP address");
}

/// Attempt to connect using valid database username/password & valid Amazon RDS hostname.
#[tokio::test]
async fn sqlx_mysql_iam_valid_connection_properties() {
    let info = common::env_info();
    let Some(target) = iam_setup(&info) else {
        return;
    };
    let props = AwsIamProps::new(&info, &iam_username(&info), ANY_PASSWORD);

    connect_sqlx_mysql(&props, &target)
        .await
        .expect("IAM authentication with valid properties");
}

/// Attempt to connect using valid database username, valid Amazon RDS hostname, but
/// no password. The strongest case here: nothing but the IAM token can authenticate it.
#[tokio::test]
async fn sqlx_mysql_iam_valid_connection_properties_no_password() {
    let info = common::env_info();
    let Some(target) = iam_setup(&info) else {
        return;
    };
    let props = AwsIamProps::new(&info, &iam_username(&info), "");

    connect_sqlx_mysql(&props, &target)
        .await
        .expect("IAM authentication with no password supplied");
}
