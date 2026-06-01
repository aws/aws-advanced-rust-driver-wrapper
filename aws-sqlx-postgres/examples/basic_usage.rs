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
//! Shows Proposal B integration:
//! - Open pipeline: instantiates ClientWrapper holding PgConnection
//! - Execute pipeline: Executor methods use inner via client_wrapper
//! - unwrap() for driver-specific access
//!
//! Run with: cargo run -p aws-sqlx-postgres --example basic_usage
//! Set DATABASE_URL for PostgreSQL (e.g. postgres://user:pass@host:5432/db)

use aws_sqlx_postgres::AwsPgConnection;
use sqlx::Row;

const TOPOLOGY_QUERY: &str = r#"
    SELECT SERVER_ID
    FROM pg_catalog.aurora_replica_status()
    WHERE EXTRACT(EPOCH FROM (pg_catalog.NOW() - LAST_UPDATE_TIMESTAMP)) <= 300
       OR SESSION_ID = 'MASTER_SESSION_ID'
       OR LAST_UPDATE_TIMESTAMP IS NULL
"#;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();

    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:MyPasswordIsWeak!1@database-1.cluster-c5sg2o0ks7p7.us-east-1.rds.amazonaws.com/postgres?sslmode=require".to_string());

    // Open pipeline: creates ClientWrapper holding PgConnection
    let mut conn = AwsPgConnection::connect(&url).await?;

    // Query Aurora topology (replica status) — no transaction
    let rows = sqlx::query(TOPOLOGY_QUERY).fetch_all(&mut conn).await?;

    // Transaction: begin() returns a guard; every query inside routes through the same client_wrapper.
    let mut tx = conn.begin().await?;
    let tx_rows: Vec<_> = sqlx::query(TOPOLOGY_QUERY).fetch_all(&mut tx).await?;
    let tx_row_count = tx_rows.len();
    tx.commit().await?;

    println!("SERVER_ID (outside transaction):");
    for row in &rows {
        let server_id: String = row.get("server_id");
        println!("  {}", server_id);
    }
    println!("SERVER_ID (inside transaction, {} rows):", tx_row_count);
    for row in &tx_rows {
        let server_id: String = row.get("server_id");
        println!("  {}", server_id);
    }

    Ok(())
}
