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

//! Smoke-test binary for the AWS Advanced Rust Driver Wrapper integration setup.
//!
//! Proves the plumbing (Java host -> container -> `TEST_ENV_INFO_JSON` -> cluster)
//! by connecting through the sqlx and tokio Postgres wrappers and running the
//! deployment-appropriate connectivity query. The real per-scenario tests live in
//! `tests/` and share the same harness (`src/lib.rs`); this binary is a thin,
//! lib-backed entry point kept so the host can `cargo run` a quick check.

use aws_rust_integration_tests::{
    DatabaseEngine, Target, TestEnvironmentInfo, instance_id_sql, rustls_config, sqlx_pg_url,
    tokio_conn_str,
};
use aws_sqlx_postgres::AwsPgConnection;
use aws_tokio_postgres::{AwsGenericClient, connect};
use tokio_postgres_rustls::MakeRustlsConnect;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Connect via aws-tokio-postgres and run the connectivity query.
async fn check_tokio(info: &TestEnvironmentInfo, target: &Target) -> Result<(), BoxError> {
    let tls = MakeRustlsConnect::new(rustls_config()?);
    let mut client = connect(&tokio_conn_str(target), tls).await?;
    match instance_id_sql(info.request.engine, info.request.deployment) {
        Some(sql) => {
            let row = client.query_one(sql, &[]).await?;
            let id: String = row.get(0);
            if id.is_empty() {
                return Err("tokio-postgres instance-id query returned empty".into());
            }
        }
        None => {
            let row = client.query_one("SELECT 1", &[]).await?;
            let value: i32 = row.get(0);
            if value != 1 {
                return Err(format!("tokio-postgres SELECT 1 returned {value}").into());
            }
        }
    }
    Ok(())
}

/// Connect via aws-sqlx-postgres and run the connectivity query.
async fn check_sqlx(info: &TestEnvironmentInfo, target: &Target) -> Result<(), BoxError> {
    use sqlx::Row;
    let mut conn = AwsPgConnection::connect(&sqlx_pg_url(target)).await?;
    match instance_id_sql(info.request.engine, info.request.deployment) {
        Some(sql) => {
            let row = sqlx::query(sql).fetch_one(&mut conn).await?;
            let id: String = row.get(0);
            if id.is_empty() {
                return Err("sqlx instance-id query returned empty".into());
            }
        }
        None => {
            let row = sqlx::query("SELECT 1").fetch_one(&mut conn).await?;
            let value: i32 = row.get(0);
            if value != 1 {
                return Err(format!("sqlx SELECT 1 returned {value}").into());
            }
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Info)
        .init();

    let info = match TestEnvironmentInfo::from_env() {
        Ok(i) => i,
        Err(e) => {
            eprintln!("[smoke-test] failed to read test environment: {e}");
            return std::process::ExitCode::FAILURE;
        }
    };

    // Basic connectivity is Postgres-only in this container today.
    if info.request.engine != DatabaseEngine::Pg {
        eprintln!(
            "[smoke-test] engine {:?} not supported by this smoke test (PG only)",
            info.request.engine
        );
        return std::process::ExitCode::FAILURE;
    }

    let target = match Target::from_env_info(&info) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("[smoke-test] failed to resolve target: {e}");
            return std::process::ExitCode::FAILURE;
        }
    };
    println!(
        "[smoke-test] target endpoint: {}:{}",
        target.host, target.port
    );

    let mut ok = true;

    match check_tokio(&info, &target).await {
        Ok(()) => println!("[smoke-test] aws-tokio-postgres: connectivity OK"),
        Err(e) => {
            eprintln!("[smoke-test] aws-tokio-postgres FAILED: {e}");
            ok = false;
        }
    }

    match check_sqlx(&info, &target).await {
        Ok(()) => println!("[smoke-test] aws-sqlx-postgres: connectivity OK"),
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
