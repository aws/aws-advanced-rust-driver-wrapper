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

//! Manual validation: verify that sql_state is correctly extracted from driver errors.
//!
//! This example connects to a real PostgreSQL instance and triggers known errors,
//! then validates that the SQLSTATE is accessible from `Error::Driver(DriverError)`.
//!
//! Run with: cargo run -p aws-advanced-rust-wrapper-tokio-postgres --example validate_sql_state
//!
//! Required env vars:
//!   DB_HOST     – PostgreSQL/RDS endpoint
//!   DB_USER     – database user
//!   DB_PASSWORD – database password
//!
//! Optional env vars:
//!   DB_PORT     – defaults to 5432
//!   DB_NAME     – defaults to "postgres"
//!   RDS_CA_BUNDLE – path to RDS CA bundle (defaults to examples/global-bundle.pem)

use aws_advanced_rust_wrapper_core::Error;
use aws_advanced_rust_wrapper_tokio_postgres::{App, AwsGenericClient, connect};
use rustls::ClientConfig;
use rustls::RootCertStore;
use rustls::crypto::aws_lc_rs;
use std::io::BufReader;
use std::sync::Arc;
use tokio_postgres_rustls::MakeRustlsConnect;

const DEFAULT_RDS_CA_BUNDLE: &str =
    concat!(env!("CARGO_MANIFEST_DIR"), "/examples/global-bundle.pem");

fn rustls_config() -> Result<ClientConfig, Box<dyn std::error::Error + Send + Sync>> {
    let mut root_store = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };

    let bundle_path = std::env::var("RDS_CA_BUNDLE")
        .ok()
        .unwrap_or_else(|| DEFAULT_RDS_CA_BUNDLE.to_string());
    if std::path::Path::new(&bundle_path).exists() {
        let pem = std::fs::read(&bundle_path)?;
        let mut reader = BufReader::new(pem.as_slice());
        for cert in rustls_pemfile::certs(&mut reader) {
            let cert = cert?;
            let _ = root_store.add(cert);
        }
    }

    Ok(
        ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(root_store)
            .with_no_client_auth(),
    )
}

/// Helper to extract SQLSTATE from an Error.
fn extract_sql_state(err: &Error) -> Option<String> {
    match err {
        Error::Driver(driver_err) => driver_err.info.sql_state.clone(),
        _ => None,
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Load .env file from workspace root (ok if missing)
    dotenvy::dotenv().ok();

    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Info)
        .init();

    let host = std::env::var("DB_HOST").expect("DB_HOST must be set");
    let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".to_string());
    let user = std::env::var("DB_USER").expect("DB_USER must be set");
    let password = std::env::var("DB_PASSWORD").expect("DB_PASSWORD must be set");
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "postgres".to_string());

    let app = App::new();

    println!("=== SQL State Extraction Validation ===\n");

    // --- Test 1: Query non-existent table → expect SQLSTATE 42P01 ---
    println!("Test 1: Query non-existent table → expect SQLSTATE 42P01");
    {
        let conn_str = format!(
            "host={host} port={port} user={user} password={password} dbname={dbname} sslmode=require"
        );
        let tls = MakeRustlsConnect::new(rustls_config().map_err(Error::from)?);
        let mut client = connect(&app, &conn_str, tls).await?;

        let result = client
            .query("SELECT * FROM this_table_does_not_exist_12345", &[])
            .await;

        match &result {
            Err(err) => {
                let sql_state = extract_sql_state(err);
                println!("  ✓ Got error with sql_state = {:?}", sql_state);
                assert_eq!(
                    sql_state.as_deref(),
                    Some("42P01"),
                    "Expected SQLSTATE 42P01 (undefined_table)"
                );
                println!("  ✓ PASS: sql_state is correctly '42P01'\n");
            }
            Ok(_) => {
                println!("  ✗ FAIL: Query unexpectedly succeeded\n");
                return Err("Expected error but query succeeded".into());
            }
        }
    }

    // --- Test 2: Syntax error → expect SQLSTATE 42601 ---
    println!("Test 2: Execute invalid SQL → expect SQLSTATE 42601");
    {
        let conn_str = format!(
            "host={host} port={port} user={user} password={password} dbname={dbname} sslmode=require"
        );
        let tls = MakeRustlsConnect::new(rustls_config().map_err(Error::from)?);
        let mut client = connect(&app, &conn_str, tls).await?;

        let result = client.query("SELEC INVALID SYNTAX HERE", &[]).await;

        match &result {
            Err(err) => {
                let sql_state = extract_sql_state(err);
                println!("  ✓ Got error with sql_state = {:?}", sql_state);
                assert_eq!(
                    sql_state.as_deref(),
                    Some("42601"),
                    "Expected SQLSTATE 42601 (syntax_error)"
                );
                println!("  ✓ PASS: sql_state is correctly '42601'\n");
            }
            Ok(_) => {
                println!("  ✗ FAIL: Query unexpectedly succeeded\n");
                return Err("Expected error but query succeeded".into());
            }
        }
    }

    // --- Test 3: Connection to invalid host → expect a connection-exception state ---
    // A transport-level connect failure is mapped to 08001 (unable to connect) so the
    // failover plugin classifies it as a network error. A connect timeout carries no
    // I/O error and keeps sql_state = None.
    println!("Test 3: Connect to invalid host → expect sql_state = 08001 or None (not a DB error)");
    {
        let conn_str = format!(
            "host=192.0.2.1 port=5432 user={user} password={password} dbname={dbname} connect_timeout=3000"
        );
        let tls = MakeRustlsConnect::new(rustls_config().map_err(Error::from)?);
        let result = connect(&app, &conn_str, tls).await;

        match &result {
            Err(err) => {
                let sql_state = extract_sql_state(err);
                println!("  ✓ Got error with sql_state = {:?}", sql_state);
                assert!(
                    matches!(sql_state.as_deref(), None | Some("08001")),
                    "Expected sql_state = 08001 or None for a connection-level failure, got {:?}",
                    sql_state
                );
                println!("  ✓ PASS: sql_state is a connection-level state\n");
            }
            Ok(_) => {
                println!(
                    "  ⚠ SKIP: Connection unexpectedly succeeded (unreachable host was reachable?)\n"
                );
            }
        }
    }

    // --- Test 4: Invalid password → expect SQLSTATE 28P01 (invalid_password) ---
    println!("Test 4: Connect with wrong password → expect SQLSTATE 28P01");
    {
        let conn_str = format!(
            "host={host} port={port} user={user} password=definitely_wrong_password_xyz dbname={dbname} sslmode=require"
        );
        let tls = MakeRustlsConnect::new(rustls_config().map_err(Error::from)?);
        let result = connect(&app, &conn_str, tls).await;

        match &result {
            Err(err) => {
                let sql_state = extract_sql_state(err);
                println!("  ✓ Got error with sql_state = {:?}", sql_state);
                // Could be 28P01 (invalid_password) or 28000 (invalid_authorization_specification)
                assert!(
                    sql_state.as_deref() == Some("28P01") || sql_state.as_deref() == Some("28000"),
                    "Expected SQLSTATE 28P01 or 28000, got {:?}",
                    sql_state
                );
                println!("  ✓ PASS: sql_state correctly identifies auth error\n");
            }
            Ok(_) => {
                println!("  ✗ FAIL: Connection unexpectedly succeeded with wrong password\n");
                return Err("Expected auth error but connected".into());
            }
        }
    }

    println!("=== All validations passed! ===");
    println!("Confirmed: sql_state is correctly extracted from PostgreSQL wire protocol errors.");
    Ok(())
}
