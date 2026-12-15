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

//! Example: transactions over a pooled connection.
//!
//! A pooled connection tracks its own transaction state for the lifetime of the
//! checkout, so the pipeline's in-transaction gating works exactly as it does on
//! a direct connection. This example proves the full lifecycle end-to-end:
//!
//! 1. Connect through a `pooled_profile` (every connection shares per-host pools).
//! 2. `BEGIN` a transaction, run statements inside it, and `COMMIT`.
//! 3. Re-read outside the transaction to confirm the committed row is visible.
//! 4. `BEGIN` again, write, then `ROLLBACK`, and confirm the row is gone.
//!
//! If pooled connections did not track transaction state, step 2's first
//! statement would fail with "transaction is not active".
//!
//! Run with: cargo run -p aws-advanced-rust-wrapper-tokio-postgres --features deadpool-internal-pooling --example pooled_transaction
//!
//! Required env vars:
//!   DB_HOST     – RDS instance endpoint (an instance host, not the cluster URL)
//!   DB_USER     – database user
//!   DB_PASSWORD – database password
//!
//! Optional env vars:
//!   DB_PORT       – defaults to 5432
//!   DB_NAME       – defaults to "postgres"
//!   CLUSTER_ID    – pool cluster id (defaults to DB_HOST)
//!   RDS_CA_BUNDLE – path to RDS CA bundle (defaults to examples/global-bundle.pem)

use aws_advanced_rust_wrapper_core::Error;
use aws_advanced_rust_wrapper_deadpool_internal_pooling::PoolSizing;
use aws_advanced_rust_wrapper_tokio_postgres::{
    App, AwsGenericClient, connect_with_profile, pooled_profile,
};
use rustls::ClientConfig;
use rustls::RootCertStore;
use rustls::crypto::aws_lc_rs;
use std::io::BufReader;
use std::sync::Arc;
use tokio_postgres_rustls::MakeRustlsConnect;

/// Default path to RDS CA bundle in the examples folder.
const DEFAULT_RDS_CA_BUNDLE: &str =
    concat!(env!("CARGO_MANIFEST_DIR"), "/examples/global-bundle.pem");

/// Profile name registered on the app for pooled transactions.
const PROFILE_NAME: &str = "pooled-tx";

/// A temporary table unique to this run so it never collides with real data.
const TABLE: &str = "aws_wrapper_pooled_tx_demo";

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
    let port: u16 = std::env::var("DB_PORT")
        .unwrap_or_else(|_| "5432".to_string())
        .parse()
        .expect("DB_PORT must be a number");
    let user = std::env::var("DB_USER").expect("DB_USER must be set");
    let password = std::env::var("DB_PASSWORD").expect("DB_PASSWORD must be set");
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "postgres".to_string());
    let cluster_id = std::env::var("CLUSTER_ID").unwrap_or_else(|_| host.clone());

    let conn_str = format!(
        "host={host} port={port} user={user} password={password} dbname={dbname} sslmode=require"
    );

    let tls = MakeRustlsConnect::new(rustls_config().map_err(Error::from)?);

    // Register a pooled profile so every connection resolving it shares the same
    // per-host pools. The transaction API is identical to the non-pooled path.
    let profile = pooled_profile(PROFILE_NAME, PoolSizing::default(), cluster_id, tls.clone())?;
    let mut app = App::new();
    app.add_or_replace_profile(profile);

    let mut client = connect_with_profile(&app, &conn_str, tls, PROFILE_NAME).await?;

    // Fresh table for the demo.
    client
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS {TABLE}; CREATE TABLE {TABLE} (id INT PRIMARY KEY, label TEXT)"
        ))
        .await?;
    println!("Prepared table {TABLE}");

    // ── Committed transaction ────────────────────────────────────────────────
    // BEGIN → statements inside the tx → COMMIT. The first statement below only
    // succeeds because the pooled connection reports its state as Active.
    {
        let mut txn = client.transaction().await?;
        let n = txn
            .execute(
                &format!("INSERT INTO {TABLE} (id, label) VALUES ($1, $2)"),
                &[&1_i32, &"committed"],
            )
            .await?;
        println!("In-transaction INSERT affected {n} row(s)");
        txn.commit().await?;
        println!("Committed");
    }

    let rows = client
        .query(
            &format!("SELECT label FROM {TABLE} WHERE id = $1"),
            &[&1_i32],
        )
        .await?;
    let committed_visible = rows.len() == 1;
    println!("After commit, id=1 present: {committed_visible}");

    // ── Rolled-back transaction ──────────────────────────────────────────────
    // BEGIN → write → ROLLBACK. The write must not survive.
    {
        let mut txn = client.transaction().await?;
        txn.execute(
            &format!("INSERT INTO {TABLE} (id, label) VALUES ($1, $2)"),
            &[&2_i32, &"rolled-back"],
        )
        .await?;
        txn.rollback().await?;
        println!("Rolled back");
    }

    let rows = client
        .query(
            &format!("SELECT label FROM {TABLE} WHERE id = $1"),
            &[&2_i32],
        )
        .await?;
    let rollback_gone = rows.is_empty();
    println!("After rollback, id=2 absent: {rollback_gone}");

    // Cleanup.
    client
        .batch_execute(&format!("DROP TABLE IF EXISTS {TABLE}"))
        .await?;

    if committed_visible && rollback_gone {
        println!("POOLED TRANSACTIONS CONFIRMED: commit persisted and rollback discarded.");
        Ok(())
    } else {
        Err(Error::configuration(
            "pooled transaction validation failed: commit/rollback did not behave as expected",
        ))
    }
}
