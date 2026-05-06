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

//! Example: connect and query using aws-tokio-postgres.
//!
//! API matches tokio-postgres: `client.transaction().await?`, then
//! `tx.query()` / `tx.query_one()` / `tx.execute()` / `tx.commit().await?`.
//!
//! Run with: cargo run -p aws-tokio-postgres --example basic_usage
//! Set DATABASE_URL or use default (RDS Aurora with sslmode=require).
//!
//! Uses rustls with Mozilla roots. Loads the RDS CA bundle from RDS_CA_BUNDLE
//! or, if unset, from examples/global-bundle.pem (next to this file).

use aws_tokio_postgres::{connect, AwsGenericClient, WrapError};
use rustls::ClientConfig;
use rustls::RootCertStore;
use std::io::BufReader;
use tokio_postgres_rustls::MakeRustlsConnect;

/// Default path to RDS CA bundle in the examples folder.
const DEFAULT_RDS_CA_BUNDLE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/global-bundle.pem");

fn rustls_config() -> Result<ClientConfig, Box<dyn std::error::Error + Send + Sync>> {
    let mut root_store = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };

    let bundle_path = std::env::var("RDS_CA_BUNDLE").ok().unwrap_or_else(|| DEFAULT_RDS_CA_BUNDLE.to_string());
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
async fn main() -> Result<(), WrapError> {
    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();

    let conn_str = std::env::var("DATABASE_URL").unwrap_or_else(|_| {
        "host=database-1.cluster-c5sg2o0ks7p7.us-east-1.rds.amazonaws.com port=5432 user=postgres password=MyPasswordIsWeak!1 dbname=postgres sslmode=require".to_string()
    });

    let tls = MakeRustlsConnect::new(rustls_config().map_err(|e| {
        WrapError::Plugin(e)
    })?);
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
        .query_one("SELECT COUNT(*) FROM pg_catalog.aurora_replica_status()", &[])
        .await?;
    let count: i64 = row.get(0);
    println!("count in tx = {}", count);

    tx.commit().await?;

    Ok(())
}
