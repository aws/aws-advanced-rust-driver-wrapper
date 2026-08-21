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

//! Example: connect and query using aws-tokio-postgres with AWS IAM authentication.
//!
//! API matches tokio-postgres: `client.transaction().await?`, then
//! `tx.query()` / `tx.query_one()` / `tx.execute()` / `tx.commit().await?`.
//!
//! Run with: cargo run -p aws-tokio-postgres --example aws_iam_auth
//!
//! Required env vars:
//!   DB_HOST          – RDS cluster endpoint
//!   DB_USER          – database user
//!   WRAPPER_PLUGINS  – plugin list (e.g. "iam")
//!   IAM_REGION       – AWS region for IAM authentication
//!
//! Optional env vars:
//!   DB_PORT                        – defaults to 5432
//!   DB_NAME                        – defaults to "postgres"
//!   IAM_EXPIRATION                 – defaults to "870"
//!   IAM_TOKEN_EXPIRATION           – defaults to "900"
//!   IAM_ACCESS_TOKEN_PROPERTY_NAME – defaults to "password"
//!   RDS_CA_BUNDLE                  – path to RDS CA bundle (defaults to examples/global-bundle.pem)

use aws_advanced_rust_driver_wrapper_core::PluginError;
use aws_tokio_postgres::{AwsGenericClient, connect};
use rustls::ClientConfig;
use rustls::RootCertStore;
use std::io::BufReader;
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

    Ok(ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth())
}

#[tokio::main]
async fn main() -> Result<(), PluginError> {
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("Failed to install default CryptoProvider");

    dotenvy::dotenv().ok();

    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();

    let host = std::env::var("DB_HOST").expect("DB_HOST must be set");
    let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".to_string());
    let user = std::env::var("DB_USER").expect("DB_USER must be set");
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "postgres".to_string());
    let wrapper_plugins = std::env::var("WRAPPER_PLUGINS").expect("WRAPPER_PLUGINS must be set");
    let iam_region = std::env::var("IAM_REGION").expect("IAM_REGION must be set");
    // let iam_expiration = std::env::var("IAM_EXPIRATION").unwrap_or_else(|_| "870".to_string());
    // let iam_token_expiration =
    //     std::env::var("IAM_TOKEN_EXPIRATION").unwrap_or_else(|_| "900".to_string());
    // let iam_access_token_property_name =
    //     std::env::var("IAM_ACCESS_TOKEN_PROPERTY_NAME").unwrap_or_else(|_| "password".to_string());

    let conn_str = format!(
        "host={host} port={port} user={user} dbname={dbname} sslmode=require wrapperPlugins={wrapper_plugins} iamRegion={iam_region}"
    );

    // Alternatively connection string using all IAM authentication plugin parameters
    // let conn_str = format!(
    //     "host={host} port={port} user={user} dbname={dbname} sslmode=require wrapperPlugins={wrapper_plugins} iamRegion={iam_region} iamExpiration={iam_expiration} iamTokenExpiration={iam_token_expiration} iamAccessTokenPropertyName={iam_access_token_property_name}"
    // );

    let tls = MakeRustlsConnect::new(rustls_config().map_err(PluginError::from)?);
    let mut client = connect(&conn_str, tls).await?;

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
