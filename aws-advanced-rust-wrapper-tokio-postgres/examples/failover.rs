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

//! Example: strict_writer failover using aws-advanced-rust-wrapper-tokio-postgres.
//!
//! Connects to an Aurora PostgreSQL cluster through the failover plugin in
//! `strict_writer` mode, then waits for you to trigger a failover and reacts to
//! the outcome, which surfaces as `Error::Failover(..)`. The failover is
//! triggered out of band so the example needs no AWS SDK dependency — run it,
//! then from another terminal start a failover:
//!
//! ```sh
//! aws rds failover-db-cluster --db-cluster-identifier <your-cluster-id>
//! ```
//!
//! Targeting a reader as the failover target guarantees the writer moves:
//!
//! ```sh
//! aws rds failover-db-cluster \
//!     --db-cluster-identifier <your-cluster-id> \
//!     --target-db-instance-identifier <a-reader-instance-id>
//! ```
//!
//! Failover outcomes (see `FailoverError`):
//!   - `Success`                 → connection is valid on a new host; retry the operation.
//!   - `TransactionStateUnknown` → connection is valid; restart the whole transaction.
//!   - `Failed`                  → connection is dead; open a new one.
//!
//! Run with: cargo run -p aws-advanced-rust-wrapper-tokio-postgres --example failover
//!
//! Required env vars:
//!   DB_HOST       – Aurora cluster (writer) endpoint
//!   DB_USER       – database user
//!   DB_PASSWORD   – database password
//!
//! Optional env vars:
//!   DB_PORT       – defaults to 5432
//!   DB_NAME       – defaults to "postgres"
//!   RDS_CA_BUNDLE – path to RDS CA bundle (defaults to examples/global-bundle.pem)

use std::io::BufReader;
use std::sync::Arc;
use std::time::Duration;

use aws_advanced_rust_wrapper_core::{App, Error};
use aws_advanced_rust_wrapper_tokio_postgres::FailoverError;
use aws_advanced_rust_wrapper_tokio_postgres::{AwsGenericClient, connect};
use rustls::ClientConfig;
use rustls::RootCertStore;
use rustls::crypto::aws_lc_rs;
use tokio_postgres_rustls::MakeRustlsConnect;

/// Default path to RDS CA bundle in the examples folder.
const DEFAULT_RDS_CA_BUNDLE: &str =
    concat!(env!("CARGO_MANIFEST_DIR"), "/examples/global-bundle.pem");

/// Returns the server id of the instance currently serving this connection.
const WHOAMI_QUERY: &str = "SELECT aurora_db_instance_identifier()";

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

/// Reads the current instance id so we can observe the writer change across failover.
async fn current_instance(client: &mut impl AwsGenericClient) -> Result<String, Error> {
    let row = client.query_one(WHOAMI_QUERY, &[]).await?;
    Ok(row.get(0))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    dotenvy::dotenv().ok();

    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Info)
        .init();

    let host = std::env::var("DB_HOST").expect("DB_HOST must be set");
    let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".to_string());
    let user = std::env::var("DB_USER").expect("DB_USER must be set");
    let password = std::env::var("DB_PASSWORD").expect("DB_PASSWORD must be set");
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "postgres".to_string());

    // wrapper_plugins=failover + failover_mode=strict_writer: always reconnect to the writer.
    let conn_str = format!(
        "host={host} port={port} user={user} password={password} dbname={dbname} \
         sslmode=require wrapper_plugins=failover failover_mode=strict_writer"
    );

    let tls = MakeRustlsConnect::new(rustls_config()?);
    let app = App::new();
    let mut client = connect(&app, &conn_str, tls).await?;

    let before = current_instance(&mut client).await?;
    println!("Connected to writer instance: {before}");
    println!(
        "Now trigger a failover from another terminal, e.g.:\n    \
         aws rds failover-db-cluster --db-cluster-identifier <your-cluster-id>"
    );

    // Keep querying the connection. On a clean Aurora failover the old writer's
    // connection stays usable until the server closes it (around the time the
    // failover completes). That close surfaces as a network error, which the
    // failover plugin reacts to by failing over to the new writer and returning
    // Error::Failover.
    println!("Querying the connection until failover takes effect...");
    loop {
        match current_instance(&mut client).await {
            Ok(instance) if instance == before => {
                // Connection still on the old writer; failover hasn't severed it yet.
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            Ok(after) => {
                // Query succeeded on a different instance — already recovered.
                println!("Connection moved without an error: {before} -> {after}");
                break;
            }
            Err(Error::Failover(FailoverError::Success { .. })) => {
                println!("Failover succeeded. Retrying the operation on the recovered connection.");
                let after = current_instance(&mut client).await?;
                println!("Before failover: {before}; after failover: {after}");
                break;
            }
            Err(Error::Failover(FailoverError::TransactionStateUnknown { .. })) => {
                println!(
                    "Failover succeeded mid-transaction; the transaction outcome is unknown. \
                     Restart the transaction."
                );
                let after = current_instance(&mut client).await?;
                println!("Before failover: {before}; after failover: {after}");
                break;
            }
            Err(Error::Failover(FailoverError::Failed { cause })) => {
                println!("Failover failed ({cause}); the connection is dead. Opening a new one.");
                let tls = MakeRustlsConnect::new(rustls_config()?);
                client = connect(&app, &conn_str, tls).await?;
                let after = current_instance(&mut client).await?;
                println!("Before failover: {before}; after failover: {after}");
                break;
            }
            Err(other) => return Err(other.into()),
        }
    }

    println!("Done.");
    Ok(())
}
