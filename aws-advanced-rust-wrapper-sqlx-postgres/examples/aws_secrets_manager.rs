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

//! Example demonstrating AwsPgConnection with the AWS Secrets Manager plugin
//! (`aws_secrets_manager`, the stale-while-revalidate variant).
//!
//! The plugin fetches the database credentials from an AWS Secrets Manager
//! secret and injects them as the connection `user`/`password`, so no password
//! is provided in the URL. Credentials are cached and shared across every
//! connection opened from the same `App`.
//!
//! Shows the plugin chain integration:
//! - Open pipeline: instantiates ClientWrapper holding PgConnection
//! - Execute pipeline: Executor methods route through the plugin chain via client_wrapper
//!
//! Run with: cargo run -p aws-advanced-rust-wrapper-sqlx-postgres --features aws-secrets-manager --example aws_secrets_manager
//!
//! Required env vars:
//!   DB_HOST                    – RDS cluster endpoint
//!   WRAPPER_PLUGINS            - plugin list (e.g. "aws_secrets_manager")
//!   SECRETS_MANAGER_SECRET_ID  – secret name or ARN holding the DB credentials
//!
//! Optional env vars:
//!   DB_PORT                             – defaults to 5432
//!   DB_NAME                             – defaults to "postgres"
//!   SECRETS_MANAGER_REGION              – defaults to "us-east-1"
//!   SECRETS_MANAGER_ENDPOINT            – custom Secrets Manager endpoint
//!   SECRETS_MANAGER_USERNAME_PROPERTY   – JSON key for the username (defaults to "username")
//!   SECRETS_MANAGER_PASSWORD_PROPERTY   – JSON key for the password (defaults to "password")
//!   SECRETS_MANAGER_EXPIRATION_SEC      – credential cache expiration in seconds (defaults to "870")

use aws_advanced_rust_wrapper_sqlx_postgres::{App, AwsPgConnection};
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
    // With the `aws-secrets-manager` feature enabled, the AWS SDK links rustls's
    // aws-lc-rs crypto backend alongside sqlx's ring backend. rustls then has no
    // unambiguous default provider, which makes sqlx's TLS handshake fail at
    // runtime. Install `ring` as the process-wide default before connecting.
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("failed to install default rustls CryptoProvider");

    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();

    let host = std::env::var("DB_HOST").expect("DB_HOST must be set");
    let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".to_string());
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "postgres".to_string());
    let wrapper_plugins = std::env::var("WRAPPER_PLUGINS").expect("WRAPPER_PLUGINS must be set");
    let secret_id =
        std::env::var("SECRETS_MANAGER_SECRET_ID").expect("SECRETS_MANAGER_SECRET_ID must be set");
    let region =
        std::env::var("SECRETS_MANAGER_REGION").unwrap_or_else(|_| "us-east-1".to_string());

    // Optional AWS Secrets Manager Plugin properties
    // let endpoint = std::env::var("SECRETS_MANAGER_ENDPOINT").unwrap_or_default();
    let username_property = std::env::var("SECRETS_MANAGER_USERNAME_PROPERTY")
        .unwrap_or_else(|_| "username".to_string());
    let password_property = std::env::var("SECRETS_MANAGER_PASSWORD_PROPERTY")
        .unwrap_or_else(|_| "password".to_string());
    let expiration_sec =
        std::env::var("SECRETS_MANAGER_EXPIRATION_SEC").unwrap_or_else(|_| "870".to_string());

    // No user/password in the URL — the Secrets Manager plugin injects the
    // credentials fetched from the secret before the connection is opened.
    // let url = format!(
    //     "postgres://{host}:{port}/{dbname}?wrapper_plugins={wrapper_plugins}&secrets_manager_secret_id={secret_id}&secrets_manager_region={region}&sslmode=require"
    // );

    // Alternative URL using optional AWS Secrets Manager Plugin properties
    // let url = format!("postgres://{host}:{port}/{dbname}?wrapper_plugins={wrapper_plugins}&secrets_manager_secret_id={secret_id}&secrets_manager_region={region}&secrets_manager_endpoint={endpoint}&secrets_manager_secret_username_property={username_property}&secrets_manager_secret_password_property={password_property}&secrets_manager_expiration_time_sec={expiration_sec}&sslmode=require");
    let url = format!(
        "postgres://{host}:{port}/{dbname}?wrapper_plugins={wrapper_plugins}&secrets_manager_secret_id={secret_id}&secrets_manager_region={region}&secrets_manager_secret_username_property={username_property}&secrets_manager_secret_password_property={password_property}&secrets_manager_expiration_time_sec={expiration_sec}&sslmode=require"
    );

    // Construct the App once. The App owns the shared CoreServicesContainer
    // (and therefore the Secrets Manager credential cache), so every connection
    // opened from this App reuses the cached credentials instead of fetching
    // the secret again each time.
    let app = App::new();
    let mut conn = AwsPgConnection::connect(&app, &url).await?;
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
