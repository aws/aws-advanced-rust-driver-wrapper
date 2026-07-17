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

//! Walking-skeleton smoke test for the AWS Advanced Rust Driver Wrapper integration setup.
//!
//! Run inside the container the Java host runner launches. It:
//!   1. reads `TEST_ENV_INFO_JSON` (the host/container contract),
//!   2. connects to the provisioned cluster endpoint through BOTH wrapper drivers
//!      (aws-tokio-postgres and aws-sqlx-postgres) and runs `SELECT 1`,
//!   3. exits 0 if both succeed, non-zero otherwise.
//!
//! Its only job is to prove the plumbing (Java host -> container -> JSON contract -> cluster).
//! Real integration scenarios (failover, topology, IAM) are follow-on work.

use std::io::BufReader;

use aws_advanced_rust_driver_wrapper_core::PluginError;
use aws_sqlx_postgres::AwsPgConnection;
use aws_tokio_postgres::{AwsGenericClient, WrapError, connect};
use rustls::{ClientConfig, RootCertStore};
use serde::Deserialize;
use tokio_postgres_rustls::MakeRustlsConnect;

/// RDS CA bundle baked into the container image (see Dockerfile.rust-test-container).
/// Kept outside /app so the workspace bind-mount does not shadow it.
const RDS_CA_BUNDLE: &str = "/certs/rds-ca-rsa2048-g1.pem";

/// Subset of the Java host's `TEST_ENV_INFO_JSON` we need for the skeleton.
/// Jackson serializes getters as camelCase, and unknown fields are ignored by default.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TestEnvironmentInfo {
    database_info: TestDatabaseInfo,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TestDatabaseInfo {
    username: String,
    password: String,
    default_db_name: String,
    cluster_endpoint: String,
    cluster_endpoint_port: u16,
}

/// The connection parameters the skeleton needs, derived from the env info.
struct Target {
    host: String,
    port: u16,
    user: String,
    password: String,
    dbname: String,
}

impl Target {
    fn from_env() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let raw = std::env::var("TEST_ENV_INFO_JSON")
            .map_err(|_| "TEST_ENV_INFO_JSON environment variable is not set")?;
        let info: TestEnvironmentInfo = serde_json::from_str(&raw)?;
        let db = info.database_info;
        Ok(Target {
            host: db.cluster_endpoint,
            port: db.cluster_endpoint_port,
            user: db.username,
            password: db.password,
            dbname: db.default_db_name,
        })
    }
}

fn rustls_config() -> Result<ClientConfig, Box<dyn std::error::Error + Send + Sync>> {
    let mut root_store = RootCertStore::empty();
    let pem = std::fs::read(RDS_CA_BUNDLE)?;
    let mut reader = BufReader::new(pem.as_slice());
    for cert in rustls_pemfile::certs(&mut reader) {
        let _ = root_store.add(cert?);
    }
    Ok(ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth())
}

/// Connect via aws-tokio-postgres and run `SELECT 1`.
async fn check_tokio(target: &Target) -> Result<(), WrapError> {
    let conn_str = format!(
        "host={} port={} user={} password={} dbname={} sslmode=require",
        target.host, target.port, target.user, target.password, target.dbname
    );
    let tls = MakeRustlsConnect::new(
        rustls_config().map_err(|e| WrapError::Plugin(PluginError::Driver(e)))?,
    );
    let mut client = connect(&conn_str, tls).await?;
    let row = client.query_one("SELECT 1", &[]).await?;
    let value: i32 = row.get(0);
    if value != 1 {
        return Err(WrapError::Plugin(PluginError::Driver(
            format!("tokio-postgres SELECT 1 returned {value}").into(),
        )));
    }
    Ok(())
}

/// Connect via aws-sqlx-postgres and run `SELECT 1`.
async fn check_sqlx(target: &Target) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use sqlx::Row;
    let url = format!(
        "postgres://{}:{}@{}:{}/{}?sslmode=require",
        target.user, target.password, target.host, target.port, target.dbname
    );
    let mut conn = AwsPgConnection::connect(&url).await?;
    let row = sqlx::query("SELECT 1").fetch_one(&mut conn).await?;
    let value: i32 = row.get(0);
    if value != 1 {
        return Err(format!("sqlx SELECT 1 returned {value}").into());
    }
    Ok(())
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Info)
        .init();

    let target = match Target::from_env() {
        Ok(t) => t,
        Err(e) => {
            eprintln!("[smoke-test] failed to read test environment: {e}");
            return std::process::ExitCode::FAILURE;
        }
    };
    println!(
        "[smoke-test] target cluster endpoint: {}:{}",
        target.host, target.port
    );

    let mut ok = true;

    match check_tokio(&target).await {
        Ok(()) => println!("[smoke-test] aws-tokio-postgres: SELECT 1 OK"),
        Err(e) => {
            eprintln!("[smoke-test] aws-tokio-postgres FAILED: {e}");
            ok = false;
        }
    }

    match check_sqlx(&target).await {
        Ok(()) => println!("[smoke-test] aws-sqlx-postgres: SELECT 1 OK"),
        Err(e) => {
            eprintln!("[smoke-test] aws-sqlx-postgres FAILED: {e}");
            ok = false;
        }
    }

    if ok {
        println!("[smoke-test] all drivers connected successfully");
        std::process::ExitCode::SUCCESS
    } else {
        std::process::ExitCode::FAILURE
    }
}
