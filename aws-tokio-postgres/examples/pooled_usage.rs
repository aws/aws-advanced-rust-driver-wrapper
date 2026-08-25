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

//! Example: connect and query through a pooled configuration profile.
//!
//! Mirrors `basic_usage`, but registers a `pooled_profile` on the `App` and
//! connects with that profile so the reader path is served from the shared
//! deadpool provider (one pool per host). The open/execute/transaction/commit
//! API is identical to the non-pooled path.
//!
//! This connects to a live Aurora cluster and exercises the pooled reader path;
//! run it against a real cluster, not in CI.
//!
//! Run with: cargo run -p aws-tokio-postgres --example pooled_usage
//!
//! Required env vars:
//!   DB_HOST     – RDS cluster endpoint
//!   DB_USER     – database user
//!   DB_PASSWORD – database password
//!
//! Optional env vars:
//!   DB_PORT     – defaults to 5432
//!   DB_NAME     – defaults to "postgres"
//!   RDS_CA_BUNDLE – path to RDS CA bundle (defaults to examples/global-bundle.pem)

use aws_advanced_rust_driver_wrapper_core::PluginError;
use aws_tokio_postgres::{App, AwsGenericClient, PoolSizing, connect_with_profile, pooled_profile};
use rustls::ClientConfig;
use rustls::RootCertStore;
use std::io::BufReader;
use tokio_postgres_rustls::MakeRustlsConnect;

/// Default path to RDS CA bundle in the examples folder.
const DEFAULT_RDS_CA_BUNDLE: &str =
    concat!(env!("CARGO_MANIFEST_DIR"), "/examples/global-bundle.pem");

/// The profile name registered for the pooled reader path.
const POOLED_PROFILE: &str = "pooled-reads";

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
    dotenvy::dotenv().ok();

    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();

    let host = std::env::var("DB_HOST").expect("DB_HOST must be set");
    let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".to_string());
    let user = std::env::var("DB_USER").expect("DB_USER must be set");
    let password = std::env::var("DB_PASSWORD").expect("DB_PASSWORD must be set");
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "postgres".to_string());

    let conn_str = format!(
        "host={host} port={port} user={user} password={password} dbname={dbname} sslmode=require"
    );

    let tls = MakeRustlsConnect::new(rustls_config().map_err(PluginError::from)?);

    // Register a pooled profile. `pooled_profile` owns a shared deadpool provider
    // for `cluster_id`, so every connection resolving this profile reuses the same
    // per-host pools. It takes the TLS connector to open raw pooled connections, so
    // clone `tls` here and keep the original for the connect call below.
    let mut app = App::new();
    app.add_or_replace_profile(pooled_profile(
        POOLED_PROFILE,
        PoolSizing::default(),
        host.clone(),
        tls.clone(),
    )?);

    // Connect through the pooled profile: this serves the connection from the
    // shared pool rather than opening a one-off direct connection.
    let mut client = connect_with_profile(&app, &conn_str, tls, POOLED_PROFILE).await?;

    // Aurora topology: server_id for replicas/writer (last update within 300s or master)
    const TOPOLOGY_QUERY: &str = r#"
        SELECT SERVER_ID
        FROM pg_catalog.aurora_replica_status()
        WHERE EXTRACT(EPOCH FROM (pg_catalog.NOW() - LAST_UPDATE_TIMESTAMP)) <= 300
           OR SESSION_ID = 'MASTER_SESSION_ID'
           OR LAST_UPDATE_TIMESTAMP IS NULL
    "#;

    // Same API as the non-pooled path: a simple query first.
    let rows = client.query(TOPOLOGY_QUERY, &[]).await?;
    println!("SERVER_ID (pooled):");
    for row in &rows {
        let server_id: String = row.get(0);
        println!("  {}", server_id);
    }

    // A transaction with query_one + commit, exercising the pooled connection's
    // open/execute/transaction/commit path.
    let mut tx = client.transaction().await?;

    let row = tx
        .query_one(
            "SELECT COUNT(*) FROM pg_catalog.aurora_replica_status()",
            &[],
        )
        .await?;
    let count: i64 = row.get(0);
    println!("count in tx (pooled) = {}", count);

    tx.commit().await?;

    Ok(())
}
