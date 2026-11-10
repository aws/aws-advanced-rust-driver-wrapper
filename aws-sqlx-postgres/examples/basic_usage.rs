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

//! Example demonstrating AwsPgConnection as a drop-in replacement for PgConnection.
//!
//! Shows the plugin chain integration:
//! - Open pipeline: instantiates ClientWrapper holding PgConnection
//! - Execute pipeline: Executor methods route through the plugin chain via client_wrapper
//!
//! Run with: cargo run -p aws-sqlx-postgres --example basic_usage
//!
//! Required env vars:
//!   DB_HOST     – RDS cluster endpoint
//!   DB_USER     – database user
//!   DB_PASSWORD – database password
//!
//! Optional env vars:
//!   DB_PORT     – defaults to 5432
//!   DB_NAME     – defaults to "postgres"

use aws_sqlx_postgres::{App, AwsPgConnection};
use sqlx::{Connection, PgConnection, Row};

const TOPOLOGY_QUERY: &str = r#"
    SELECT id, endpoint, port FROM rds_tools.show_topology('aws_rust_driver')
"#;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    dotenvy::dotenv()?;

    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();

    let host = std::env::var("DB_HOST").expect("DB_HOST must be set");
    let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".to_string());
    let user = std::env::var("DB_USER").expect("DB_USER must be set");
    let password = std::env::var("DB_PASSWORD").expect("DB_PASSWORD must be set");
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "postgres".to_string());

    let url = format!("postgres://{user}:{password}@{host}:{port}/{dbname}?sslmode=require");

    // Open pipeline: creates ClientWrapper holding PgConnection
    let app = App::new();
    let mut conn = AwsPgConnection::connect(&app, &url).await?;

    /*
    let _ = sqlx::query("CREATE EXTENSION rds_tools")
        .fetch_all(&mut conn)
        .await?;
    let _ = sqlx::query("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA rds_tools TO postgres")
        .fetch_all(&mut conn)
        .await?;
    */

    // Query Aurora topology (replica status) — no transaction
    let rows = sqlx::query(TOPOLOGY_QUERY).fetch_all(&mut conn).await?;

    // Transaction: begin() returns a guard; every query inside routes through the same client_wrapper.
    let mut tx = conn.begin().await?;
    let tx_rows: Vec<_> = sqlx::query(TOPOLOGY_QUERY).fetch_all(&mut tx).await?;
    let tx_row_count = tx_rows.len();
    tx.commit().await?;

    println!("SERVER_ID (outside transaction):");
    for row in &rows {
        let server_id: String = row.get("id");
        println!("  {}", server_id);
    }
    println!("SERVER_ID (inside transaction, {} rows):", tx_row_count);
    for row in &tx_rows {
        let server_id: String = row.get("id");
        println!("  {}", server_id);
    }

    Ok(())
}
