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

//! Example demonstrating AwsMySqlConnection with AWS IAM authentication.
//!
//! Shows the plugin chain integration:
//! - Open pipeline: instantiates ClientWrapper holding MySqlConnection
//! - Execute pipeline: Executor methods route through the plugin chain via client_wrapper
//!
//! Run with: cargo run -p aws-advanced-rust-wrapper-sqlx-mysql --features iam --example aws_iam_auth
//!
//! Required env vars:
//!   DB_HOST          – RDS cluster endpoint
//!   DB_USER          – database user
//!   WRAPPER_PLUGINS  – plugin list (e.g. "iam")
//!   IAM_REGION       – AWS region for IAM authentication
//!
//! Optional env vars:
//!   DB_PORT                        – defaults to 3306
//!   DB_NAME                        – defaults to "mysql"
//!   IAM_EXPIRATION                 – defaults to "870"
//!   IAM_ACCESS_TOKEN_PROPERTY_NAME – defaults to "password"

use aws_advanced_rust_wrapper_sqlx_mysql::{App, AwsMySqlConnection};
use sqlx::Row;
// use sqlx::mysql::MySqlConnectOptions;

const TOPOLOGY_QUERY: &str = "SELECT SERVER_ID, \
     CASE WHEN SESSION_ID = 'MASTER_SESSION_ID' THEN TRUE ELSE FALSE END, \
     CPU, COALESCE(REPLICA_LAG_IN_MILLISECONDS, 0), LAST_UPDATE_TIMESTAMP \
     FROM information_schema.replica_host_status";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();

    let host = std::env::var("DB_HOST").expect("DB_HOST must be set");
    let port = std::env::var("DB_PORT").unwrap_or_else(|_| "3306".to_string());
    let user = std::env::var("DB_USER").expect("DB_USER must be set");
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "mysql".to_string());
    let wrapper_plugins = std::env::var("WRAPPER_PLUGINS").expect("WRAPPER_PLUGINS must be set");
    let iam_region = std::env::var("IAM_REGION").expect("IAM_REGION must be set");

    // Optional IAM Authentication Plugin properties
    // let iam_expiration = std::env::var("IAM_EXPIRATION").unwrap_or_else(|_| "870".to_string());
    // let iam_access_token_property_name =
    //     std::env::var("IAM_ACCESS_TOKEN_PROPERTY_NAME").unwrap_or_else(|_| "password".to_string());

    // `allows_cleartext_password=true` is required: the IAM token is carried in the
    // password field, and RDS answers with an auth switch to `mysql_clear_password`,
    // which sqlx refuses unless the plugin is enabled. The wrapper consumes this
    // property and turns it into `MySqlConnectOptions::enable_cleartext_plugin` —
    // it is not forwarded to sqlx as a query parameter, which has no key for it.
    let url = format!(
        "mysql://{user}@{host}:{port}/{dbname}?wrapper_plugins={wrapper_plugins}&iam_region={iam_region}&allows_cleartext_password=true"
    );

    // Alternative URL using optional IAM Authentication Plugin properties
    // let url = format!("mysql://{user}@{host}:{port}/{dbname}?wrapper_plugins={wrapper_plugins}&iam_region={iam_region}&iam_expiration={iam_expiration}&iam_access_token_property_name={iam_access_token_property_name}");

    // Construct the App once, outside the loop. The App owns the shared
    // CoreServicesContainer (and therefore the IAM token cache), so every
    // connection opened from this App reuses the same cached token instead of
    // generating a new one each time.
    let app = App::new();

    // Open pipeline: creates ClientWrapper holding MySqlConnection
    let mut conn = AwsMySqlConnection::connect(&app, &url).await?;
    // Query Aurora topology (replica status) — no transaction
    let rows = sqlx::query(TOPOLOGY_QUERY).fetch_all(&mut conn).await?;

    // Transaction: begin() returns a guard; every query inside routes through the same client_wrapper.
    let mut tx = conn.begin().await?;
    let tx_rows: Vec<_> = sqlx::query(TOPOLOGY_QUERY).fetch_all(&mut tx).await?;
    let tx_row_count = tx_rows.len();
    tx.commit().await?;

    println!("SERVER_ID (outside transaction):");
    for row in &rows {
        let server_id: String = row.get("SERVER_ID");
        println!("  {}", server_id);
    }
    println!("SERVER_ID (inside transaction, {} rows):", tx_row_count);
    for row in &tx_rows {
        let server_id: String = row.get("SERVER_ID");
        println!("  {}", server_id);
    }

    Ok(())
}
