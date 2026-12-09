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

//! Blue/Green status monitoring under the authentication plugins.
//!
//! Monitors open their own connections through the plugin chain. If an auth plugin
//! does not reach them they cannot authenticate, the status query never runs, and a
//! switchover goes undetected while user connections keep working — a failure with no
//! application-level symptom. Each case connects with `bg` plus one auth plugin and
//! asserts a real status was published. No switchover is triggered. One `App` per case,
//! because the provider map lives on the `App`'s `CoreServicesContainer`.

mod common;

use std::time::{Duration, Instant};

use aws_advanced_rust_wrapper_core::App;
use aws_advanced_rust_wrapper_core::monitoring::blue_green::{
    BlueGreenPhase, BlueGreenSummaryStatus,
};
use aws_advanced_rust_wrapper_sqlx_mysql::AwsMySqlConnection;
use aws_advanced_rust_wrapper_sqlx_postgres::AwsPgConnection;
use aws_advanced_rust_wrapper_tokio_postgres::{AwsGenericClient, connect as tokio_connect};
use aws_rust_integration_tests::{
    BgAuth, BoxError, SecretFixture, Target, TestDriver, allowed_drivers, bg_conn_str_with_auth,
    bg_iam_enabled, bg_secrets_manager_enabled, iam_username, rustls_config,
    secrets_manager_region,
};
use tokio_postgres_rustls::MakeRustlsConnect;

/// The default `bgd_id`, which no case overrides.
const BGD_ID: &str = "1";

/// Budget for the first status read: a connect plus one status query, not a switchover.
const STATUS_TIMEOUT: Duration = Duration::from_secs(60);

/// A driver-agnostic `App`.
enum BgApp {
    TokioPostgres(
        App<aws_advanced_rust_wrapper_tokio_postgres::TokioDriverDialect<MakeRustlsConnect>>,
    ),
    SqlxPostgres(App<aws_advanced_rust_wrapper_sqlx_postgres::SqlxPgDriverDialect>),
    SqlxMysql(App<aws_advanced_rust_wrapper_sqlx_mysql::SqlxMySqlDriverDialect>),
}

impl BgApp {
    fn new(driver: TestDriver) -> Self {
        match driver {
            TestDriver::TokioPostgres => BgApp::TokioPostgres(App::new()),
            TestDriver::SqlxPostgres => BgApp::SqlxPostgres(App::new()),
            TestDriver::SqlxMysql => BgApp::SqlxMysql(App::new()),
        }
    }

    /// Open a connection and `SELECT 1`: proves the plugin supplied usable credentials.
    async fn connect_and_query(&self, url: &str) -> Result<(), BoxError> {
        match self {
            BgApp::TokioPostgres(app) => {
                let tls = MakeRustlsConnect::new(rustls_config()?);
                let mut client = tokio_connect(app, url, tls).await?;
                let row = client.query_one("SELECT 1", &[]).await?;
                let value: i32 = row.get(0);
                assert_eq!(value, 1, "SELECT 1 must return 1");
            }
            BgApp::SqlxPostgres(app) => {
                let mut conn = AwsPgConnection::connect(app, url).await?;
                let row = sqlx::query("SELECT 1 AS one").fetch_one(&mut conn).await?;
                let value: i32 = sqlx::Row::get(&row, "one");
                assert_eq!(value, 1, "SELECT 1 must return 1");
            }
            BgApp::SqlxMysql(app) => {
                let mut conn = AwsMySqlConnection::connect(app, url).await?;
                let row = sqlx::query("SELECT 1 AS one").fetch_one(&mut conn).await?;
                let value: i32 = sqlx::Row::get(&row, "one");
                assert_eq!(value, 1, "SELECT 1 must return 1");
            }
        }
        Ok(())
    }

    fn published_status(&self) -> Option<BlueGreenSummaryStatus> {
        let core = match self {
            BgApp::TokioPostgres(app) => app.core_services(),
            BgApp::SqlxPostgres(app) => app.core_services(),
            BgApp::SqlxMysql(app) => app.core_services(),
        };
        core.storage_service
            .get_blue_green_provider(BGD_ID)
            .and_then(|provider| provider.summary_status())
    }
}

/// Poll until the monitors publish a status only a successful query could produce.
///
/// `Unknown` with an empty host-role map is what an unauthenticated monitor leaves
/// behind: the provider publishes, but every status query failed.
async fn await_published_status(app: &BgApp) -> Option<BlueGreenSummaryStatus> {
    let deadline = Instant::now() + STATUS_TIMEOUT;
    let mut last = None;
    while Instant::now() < deadline {
        if let Some(status) = app.published_status() {
            if status.phase != BlueGreenPhase::Unknown && !status.role_by_host.is_empty() {
                return Some(status);
            }
            last = Some(status);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    if let Some(status) = &last {
        log::error!(
            "[BgAuth] monitors never read a status: phase={:?}, tracked_hosts={}",
            status.phase,
            status.role_by_host.len()
        );
    } else {
        log::error!("[BgAuth] the blue/green provider never published any status");
    }
    None
}

/// Assert the monitors authenticated and read the deployment status.
fn assert_monitors_read_status(status: Option<BlueGreenSummaryStatus>, mode: &str) {
    let status = status.unwrap_or_else(|| {
        panic!(
            "[{mode}] the blue/green monitors never read a deployment status. The monitors open \
             their own connections through the plugin chain; if the chain does not supply their \
             credentials they cannot authenticate and a switchover goes undetected."
        )
    });
    log::info!(
        "[{mode}] monitors read status: phase={:?}, tracked_hosts={}",
        status.phase,
        status.role_by_host.len()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blue_green_monitors_authenticate_with_iam() {
    common::init_logging();
    let info = common::env_info();
    if !bg_iam_enabled(&info) {
        return;
    }
    let drivers = allowed_drivers(&info);
    let [driver] = drivers.as_slice() else {
        log::info!("[skip] expected exactly one enabled driver for this environment");
        return;
    };
    let driver = *driver;
    let target = Target::from_env_info(&info).expect("resolve target");
    let region = info
        .region
        .clone()
        .expect("region is required when the IAM feature is enabled");
    let user = iam_username(&info);

    let url = bg_conn_str_with_auth(
        driver,
        &target,
        BgAuth::Iam {
            user: &user,
            region: &region,
        },
    );

    let app = BgApp::new(driver);
    app.connect_and_query(&url)
        .await
        .expect("IAM authentication for a blue/green user connection");

    let status = await_published_status(&app).await;
    assert_monitors_read_status(status, "iam");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blue_green_monitors_authenticate_with_secrets_manager() {
    common::init_logging();
    let info = common::env_info();
    if !bg_secrets_manager_enabled(&info) {
        return;
    }
    let drivers = allowed_drivers(&info);
    let [driver] = drivers.as_slice() else {
        log::info!("[skip] expected exactly one enabled driver for this environment");
        return;
    };
    let driver = *driver;
    let target = Target::from_env_info(&info).expect("resolve target");
    let region = secrets_manager_region(&info);

    let secret = SecretFixture::create(&region, &target.user, &target.password)
        .await
        .expect("provision a secret holding the test database credentials");

    let url = bg_conn_str_with_auth(
        driver,
        &target,
        BgAuth::SecretsManager {
            secret_id: secret.secret_id(),
            region: &region,
        },
    );

    let app = BgApp::new(driver);
    let connected = app.connect_and_query(&url).await;
    let status = if connected.is_ok() {
        await_published_status(&app).await
    } else {
        None
    };

    // Delete the secret before asserting, so a failed assertion does not leak it.
    secret.delete().await;

    connected.expect("Secrets Manager authentication for a blue/green user connection");
    assert_monitors_read_status(status, "aws_secrets_manager");
}
