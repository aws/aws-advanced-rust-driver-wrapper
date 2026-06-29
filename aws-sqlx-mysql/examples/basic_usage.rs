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

//! Example demonstrating AwsMySqlConnection as a drop-in replacement for MySqlConnection.
//!
//! Shows the plugin chain integration:
//! - Open pipeline: instantiates ClientWrapper holding MySqlConnection
//! - Execute pipeline: Executor methods route through the plugin chain via client_wrapper
//!
//! Run with: cargo run -p aws-sqlx-mysql --example basic_usage
//!
//! Required env vars:
//!   DB_HOST     – RDS cluster endpoint
//!   DB_USER     – database user
//!   DB_PASSWORD – database password
//!
//! Optional env vars:
//!   DB_PORT     – defaults to 5432
//!   DB_NAME     – defaults to "mysql"

// use aws_sqlx_mysql::AwsMySqlConnection;
// use sqlx::Row;
//
// const TOPOLOGY_QUERY: &str = r#"
//     SELECT SERVER_ID, CASE WHEN SESSION_ID = 'MASTER_SESSION_ID' THEN TRUE ELSE FALSE END, CPU,
//         REPLICA_LAG_IN_MILLISECONDS, LAST_UPDATE_TIMESTAMP
//     FROM information_schema.replica_host_status
//     WHERE time_to_sec(timediff(now(), LAST_UPDATE_TIMESTAMP)) <= 300
//         OR SESSION_ID = 'MASTER_SESSION_ID'
// "#;
//
// #[tokio::main]
// async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
//     env_logger::Builder::from_default_env()
//         .filter_level(log::LevelFilter::Debug)
//         .init();
//
//     let host = std::env::var("DB_HOST").expect("DB_HOST must be set");
//     let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".to_string());
//     let user = std::env::var("DB_USER").expect("DB_USER must be set");
//     let password = std::env::var("DB_PASSWORD").expect("DB_PASSWORD must be set");
//     let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "mysql".to_string());
//
//     let url = format!("mysql://{user}:{password}@{host}:{port}/{dbname}?sslmode=require");
//
//     // Open pipeline: creates ClientWrapper holding MySqlConnection
//     let mut conn = AwsMySqlConnection::connect(&url).await?;
//
//     // Query Aurora topology (replica status) — no transaction
//     let rows = sqlx::query(TOPOLOGY_QUERY).fetch_all(&mut conn).await?;
//
//     // Transaction: begin() returns a guard; every query inside routes through the same client_wrapper.
//     let mut tx = conn.begin().await?;
//     let tx_rows: Vec<_> = sqlx::query(TOPOLOGY_QUERY).fetch_all(&mut tx).await?;
//     let tx_row_count = tx_rows.len();
//     tx.commit().await?;
//
//     println!("SERVER_ID (outside transaction):");
//     for row in &rows {
//         let server_id: String = row.get("server_id");
//         println!("  {}", server_id);
//     }
//     println!("SERVER_ID (inside transaction, {} rows):", tx_row_count);
//     for row in &tx_rows {
//         let server_id: String = row.get("server_id");
//         println!("  {}", server_id);
//     }
//
//     Ok(())
// }
