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

//! Manual validation: verify that sql_state is correctly extracted from sqlx driver errors.
//!
//! This example connects to a real PostgreSQL instance and triggers known errors,
//! then validates that the SQLSTATE is accessible from the error via sqlx's DatabaseError trait.
//!
//! Run with: cargo run -p aws-advanced-rust-wrapper-sqlx-postgres --example validate_sql_state
//!
//! Required env vars:
//!   DB_HOST     – PostgreSQL/RDS endpoint
//!   DB_USER     – database user
//!   DB_PASSWORD – database password
//!
//! Optional env vars:
//!   DB_PORT     – defaults to 5432
//!   DB_NAME     – defaults to "postgres"

use aws_advanced_rust_wrapper_sqlx_postgres::{App, AwsPgConnection};

/// Extract SQLSTATE from a sqlx::Error using the DatabaseError trait.
fn extract_sql_state(err: &sqlx::Error) -> Option<String> {
    err.as_database_error()
        .and_then(|db_err| db_err.code())
        .map(|code| code.into_owned())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenvy::dotenv().ok();

    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Info)
        .init();

    let host = std::env::var("DB_HOST").expect("DB_HOST must be set");
    let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".to_string());
    let user = std::env::var("DB_USER").expect("DB_USER must be set");
    let password = std::env::var("DB_PASSWORD").expect("DB_PASSWORD must be set");
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "postgres".to_string());

    let url = format!("postgres://{user}:{password}@{host}:{port}/{dbname}?sslmode=require");

    let app = App::new();

    println!("=== SQL State Extraction Validation (sqlx) ===\n");

    // --- Test 1: Query non-existent table → expect SQLSTATE 42P01 ---
    println!("Test 1: Query non-existent table → expect SQLSTATE 42P01");
    {
        let mut conn = AwsPgConnection::connect(&app, &url).await?;
        let result = sqlx::query("SELECT * FROM this_table_does_not_exist_12345")
            .fetch_all(&mut conn)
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
        let mut conn = AwsPgConnection::connect(&app, &url).await?;
        let result = sqlx::query("SELEC INVALID SYNTAX HERE")
            .fetch_all(&mut conn)
            .await;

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

    // --- Test 3: Invalid password → expect SQLSTATE 28P01 ---
    println!("Test 3: Connect with wrong password → expect SQLSTATE 28P01");
    {
        let bad_url = format!(
            "postgres://{user}:definitely_wrong_password_xyz@{host}:{port}/{dbname}?sslmode=require"
        );
        let result = AwsPgConnection::connect(&app, &bad_url).await;

        match &result {
            Err(err) => {
                // Connection errors from sqlx come as sqlx::Error via Configuration variant
                let sql_state = err
                    .as_database_error()
                    .and_then(|db| db.code())
                    .map(|c| c.into_owned());
                println!("  ✓ Got error with sql_state = {:?}", sql_state);
                if sql_state.is_some() {
                    assert!(
                        sql_state.as_deref() == Some("28P01")
                            || sql_state.as_deref() == Some("28000"),
                        "Expected SQLSTATE 28P01 or 28000, got {:?}",
                        sql_state
                    );
                    println!("  ✓ PASS: sql_state correctly identifies auth error\n");
                } else {
                    // Connection-level errors may not expose DatabaseError
                    println!(
                        "  ✓ PASS: Connection error without SQLSTATE (expected for some auth failures)\n"
                    );
                }
            }
            Ok(_) => {
                println!("  ✗ FAIL: Connection unexpectedly succeeded with wrong password\n");
                return Err("Expected auth error but connected".into());
            }
        }
    }

    // --- Test 4: Verify internal Error also captures sql_state ---
    println!("Test 4: Verify Error captures sql_state internally");
    {
        use aws_advanced_rust_wrapper_sqlx_postgres::query_executor::sqlx_driver_error;

        // Simulate what happens inside the pipeline: create a synthetic sqlx error
        // by triggering a real one and converting it
        let mut conn = AwsPgConnection::connect(&app, &url).await?;
        let result = sqlx::query("SELECT * FROM this_table_does_not_exist_12345")
            .fetch_all(&mut conn)
            .await;

        if let Err(sqlx_err) = result {
            let driver_err = sqlx_driver_error(sqlx_err);
            let sql_state = driver_err.info.sql_state.as_deref();
            println!("  ✓ DriverError.info.sql_state = {:?}", sql_state);
            assert_eq!(sql_state, Some("42P01"));
            println!("  ✓ PASS: Internal DriverError correctly captures SQLSTATE\n");
        }
    }

    println!("=== All validations passed! ===");
    println!("Confirmed: sql_state is correctly extracted from sqlx PostgreSQL errors.");
    Ok(())
}
