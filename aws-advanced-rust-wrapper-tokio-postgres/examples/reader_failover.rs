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

//! Example: strict_reader failover using aws-advanced-rust-wrapper-tokio-postgres.
//!
//! Connects to an Aurora PostgreSQL cluster through the failover plugin in
//! `strict_reader` mode, then waits for you to make the current reader
//! unavailable and reacts to the outcome, which surfaces as
//! `Error::Failover(..)`. In `strict_reader` mode the plugin always
//! reconnects to a reader, so after recovery the connection lands on a
//! (possibly different) reader instance, never the writer.
//!
//! Point `DB_HOST` at the cluster *reader* endpoint so the initial connection
//! opens against a reader. The failover is triggered out of band so the example
//! needs no AWS SDK dependency. You can force the current reader to drop its
//! connection by rebooting that reader instance from another terminal:
//!
//! ```sh
//! aws rds reboot-db-instance --db-instance-identifier <current-reader-instance-id>
//! ```
//!
//! The example prints the instance it is connected to on startup, so use that
//! id as `<current-reader-instance-id>`.
//!
//! Failover outcomes (see `FailoverError`):
//!   - `Success`                 → connection is valid on a new reader; retry the operation.
//!   - `TransactionStateUnknown` → connection is valid; restart the whole transaction.
//!   - `Failed`                  → connection is dead; open a new one.
//!
//! Run with: cargo run -p aws-advanced-rust-wrapper-tokio-postgres --example reader_failover
//!
//! Required env vars:
//!   DB_HOST       – Aurora cluster *reader* endpoint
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

/// Reads the current instance id so we can observe the reader change across failover.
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

    // wrapper_plugins=failover + failover_mode=strict_reader: always reconnect to a reader.
    let conn_str = format!(
        "host={host} port={port} user={user} password={password} dbname={dbname} \
         sslmode=require wrapper_plugins=failover failover_mode=strict_reader"
    );

    let tls = MakeRustlsConnect::new(rustls_config()?);
    let app = App::new();
    let mut client = connect(&app, &conn_str, tls).await?;

    let before = current_instance(&mut client).await?;
    println!("Connected to reader instance: {before}");
    println!(
        "Now make this reader unavailable from another terminal, e.g.:\n    \
         aws rds reboot-db-instance --db-instance-identifier {before}"
    );

    // Keep querying the connection. When the current reader goes away the server
    // severs the connection, which surfaces as a network error. The failover
    // plugin reacts by failing over to another reader and returns
    // Error::Failover.
    println!("Querying the connection until failover takes effect...");
    loop {
        match current_instance(&mut client).await {
            Ok(instance) if instance == before => {
                // Connection still on the original reader; it hasn't been severed yet.
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            Ok(after) => {
                // Query succeeded on a different reader — already recovered.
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
