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

//! Example: connect and query using aws-advanced-rust-wrapper-tokio-postgres with the AWS Secrets
//! Manager plugin (`aws_secrets_manager`, the stale-while-revalidate variant).
//!
//! The plugin fetches the database credentials from an AWS Secrets Manager
//! secret and injects them as the connection `user`/`password`, so no password
//! is provided in the connection string. Credentials are cached and shared
//! across every connection opened from the same `App`.
//!
//! API matches tokio-postgres: `client.transaction().await?`, then
//! `tx.query()` / `tx.query_one()` / `tx.execute()` / `tx.commit().await?`.
//!
//! Run with: cargo run -p aws-advanced-rust-wrapper-tokio-postgres --features aws-secrets-manager --example aws_secrets_manager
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
//!   RDS_CA_BUNDLE                       – path to RDS CA bundle (defaults to examples/global-bundle.pem)

use aws_advanced_rust_wrapper_core::{App, Error};
use aws_advanced_rust_wrapper_tokio_postgres::{AwsGenericClient, connect};
use rustls::ClientConfig;
use rustls::RootCertStore;
use rustls::crypto::aws_lc_rs;
use std::io::BufReader;
use std::sync::Arc;
use tokio_postgres_rustls::MakeRustlsConnect;

/// Default path to RDS CA bundle in the examples folder.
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

#[tokio::main]
async fn main() -> Result<(), Error> {
    dotenvy::dotenv().ok();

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
    // let username_property =
    //     std::env::var("SECRETS_MANAGER_USERNAME_PROPERTY").unwrap_or_else(|_| "username".to_string());
    // let password_property =
    //     std::env::var("SECRETS_MANAGER_PASSWORD_PROPERTY").unwrap_or_else(|_| "password".to_string());
    // let expiration_sec =
    //     std::env::var("SECRETS_MANAGER_EXPIRATION_SEC").unwrap_or_else(|_| "870".to_string());

    // No user/password in the connection string — the Secrets Manager plugin
    // injects the credentials fetched from the secret before the connection is
    // opened.
    let conn_str = format!(
        "host={host} port={port} dbname={dbname} sslmode=require wrapper_plugins={wrapper_plugins} secrets_manager_secret_id={secret_id} secrets_manager_region={region}"
    );

    // Alternative connection string using optional AWS Secrets Manager Plugin properties
    // let conn_str = format!(
    //     "host={host} port={port} dbname={dbname} sslmode=require wrapper_plugins={wrapper_plugins} secrets_manager_secret_id={secret_id} secrets_manager_region={region} secrets_manager_endpoint={endpoint} secrets_manager_secret_username_property={username_property} secrets_manager_secret_password_property={password_property} secrets_manager_expiration_time_sec={expiration_sec}"
    // );

    let tls = MakeRustlsConnect::new(rustls_config().map_err(Error::from)?);
    let app = App::new();
    let mut client = connect(&app, &conn_str, tls).await?;

    // Aurora topology: server_id for replicas/writer (last update within 300s or master)
    const TOPOLOGY_QUERY: &str = r#"
        SELECT SERVER_ID
        FROM pg_catalog.aurora_replica_status()
        WHERE EXTRACT(EPOCH FROM (pg_catalog.NOW() - LAST_UPDATE_TIMESTAMP)) <= 300
           OR SESSION_ID = 'MASTER_SESSION_ID'
           OR LAST_UPDATE_TIMESTAMP IS NULL
    "#;

    // Same API as tokio-postgres: client.transaction() -> tx, then tx.query / tx.query_one / tx.commit
    let mut tx = client.transaction().await?;

    let rows = tx.query(TOPOLOGY_QUERY, &[]).await?;
    println!("SERVER_ID (in transaction):");
    for row in &rows {
        let server_id: String = row.get(0);
        println!("  {}", server_id);
    }

    // Same pattern as tokio-postgres: tx.query_one(...), row.get(0), then commit
    let row = tx
        .query_one(
            "SELECT COUNT(*) FROM pg_catalog.aurora_replica_status()",
            &[],
        )
        .await?;
    let count: i64 = row.get(0);
    println!("count in tx = {}", count);

    tx.commit().await?;

    Ok(())
}
