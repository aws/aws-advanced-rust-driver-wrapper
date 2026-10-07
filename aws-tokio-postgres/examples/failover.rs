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

//! Example: strict-writer failover using aws-tokio-postgres.
//!
//! Connects to an Aurora PostgreSQL cluster through the failover plugin in
//! `strict-writer` mode, triggers a cluster failover with the RDS API
//! (`FailoverDBCluster`), and reacts to the failover outcome that surfaces as
//! `PluginError::Failover(..)`.
//!
//! Failover outcomes (see `FailoverError`):
//!   - `Success`                 → connection is valid on a new host; retry the operation.
//!   - `TransactionStateUnknown` → connection is valid; restart the whole transaction.
//!   - `Failed`                  → connection is dead; open a new one.
//!
//! Run with: cargo run -p aws-tokio-postgres --example failover
//!
//! Required env vars:
//!   DB_HOST            – Aurora cluster (writer) endpoint
//!   DB_USER            – database user
//!   DB_PASSWORD        – database password
//!   DB_CLUSTER_ID      – RDS cluster identifier to fail over (e.g. "my-aurora-cluster")
//!   AWS_REGION         – region the cluster lives in (e.g. "us-east-1")
//!
//! Optional env vars:
//!   DB_PORT            – defaults to 5432
//!   DB_NAME            – defaults to "postgres"
//!   RDS_CA_BUNDLE      – path to RDS CA bundle (defaults to examples/global-bundle.pem)
//!
//! AWS credentials are resolved from the default provider chain (environment,
//! profile, SSO, instance metadata, ...), the same way the AWS CLI resolves them.

use std::io::BufReader;
use std::time::Duration;

use aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError;
use aws_advanced_rust_driver_wrapper_core::{App, PluginError};
use aws_tokio_postgres::{AwsGenericClient, connect};
use rustls::ClientConfig;
use rustls::RootCertStore;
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

    Ok(ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth())
}

/// Reads the current instance id so we can observe the writer change across failover.
async fn current_instance(client: &mut impl AwsGenericClient) -> Result<String, PluginError> {
    let row = client.query_one(WHOAMI_QUERY, &[]).await?;
    Ok(row.get(0))
}

/// Requests an Aurora failover via the RDS control plane and returns once the
/// cluster reports it has entered the `failing-over` state (also guarding
/// against a throttled/no-op request looking like success).
///
/// A reader instance (different from the current writer) is chosen as the
/// failover target so the writer is guaranteed to move — otherwise Aurora may
/// re-elect the same writer and the existing connection is never disrupted.
async fn trigger_failover(
    rds: &aws_sdk_rds::Client,
    cluster_id: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let members = rds
        .describe_db_clusters()
        .db_cluster_identifier(cluster_id)
        .send()
        .await?
        .db_clusters()
        .first()
        .map(|c| c.db_cluster_members().to_vec())
        .unwrap_or_default();
    let target = members
        .iter()
        .find(|m| !m.is_cluster_writer().unwrap_or(false))
        .and_then(|m| m.db_instance_identifier())
        .map(str::to_string);

    let mut req = rds.failover_db_cluster().db_cluster_identifier(cluster_id);
    match &target {
        Some(t) => {
            println!("Requesting FailoverDBCluster for '{cluster_id}', targeting reader '{t}'...");
            req = req.target_db_instance_identifier(t);
        }
        None => {
            println!("Requesting FailoverDBCluster for '{cluster_id}' (no reader found to target)...");
        }
    }
    req.send().await?;
    println!("FailoverDBCluster request accepted; waiting for the cluster to begin failing over...");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        let resp = rds
            .describe_db_clusters()
            .db_cluster_identifier(cluster_id)
            .send()
            .await?;
        let status = resp
            .db_clusters()
            .first()
            .and_then(|c| c.status())
            .unwrap_or("unknown")
            .to_string();
        if status.eq_ignore_ascii_case("failing-over") {
            println!("Cluster is now failing over.");
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(
                "cluster never entered 'failing-over' (request may have been throttled); \
                 try again in a few minutes"
                    .into(),
            );
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("Failed to install default CryptoProvider");

    dotenvy::dotenv().ok();

    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Info)
        .init();

    let host = std::env::var("DB_HOST").expect("DB_HOST must be set");
    let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".to_string());
    let user = std::env::var("DB_USER").expect("DB_USER must be set");
    let password = std::env::var("DB_PASSWORD").expect("DB_PASSWORD must be set");
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "postgres".to_string());
    let cluster_id = std::env::var("DB_CLUSTER_ID").expect("DB_CLUSTER_ID must be set");

    // wrapperPlugins=failover + failoverMode=strict-writer: always reconnect to the writer.
    let conn_str = format!(
        "host={host} port={port} user={user} password={password} dbname={dbname} \
         sslmode=require wrapperPlugins=failover failoverMode=strict-writer"
    );

    let tls = MakeRustlsConnect::new(rustls_config()?);
    let app = App::new();
    let mut client = connect(&app, &conn_str, tls).await?;

    let before = current_instance(&mut client).await?;
    println!("Connected to writer instance: {before}");

    let aws_config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
    let rds = aws_sdk_rds::Client::new(&aws_config);

    // Trigger the failover, then keep querying the connection. On a clean
    // Aurora failover the old writer's connection stays usable until the server
    // closes it (around the time the failover completes). That close surfaces as
    // a network error, which the failover plugin reacts to by failing over to
    // the new writer and returning PluginError::Failover.
    trigger_failover(&rds, &cluster_id).await?;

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
            Err(PluginError::Failover(FailoverError::Success { .. })) => {
                println!("Failover succeeded. Retrying the operation on the recovered connection.");
                let after = current_instance(&mut client).await?;
                println!("Before failover: {before}; after failover: {after}");
                break;
            }
            Err(PluginError::Failover(FailoverError::TransactionStateUnknown { .. })) => {
                println!(
                    "Failover succeeded mid-transaction; the transaction outcome is unknown. \
                     Restart the transaction."
                );
                let after = current_instance(&mut client).await?;
                println!("Before failover: {before}; after failover: {after}");
                break;
            }
            Err(PluginError::Failover(FailoverError::Failed { cause })) => {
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
