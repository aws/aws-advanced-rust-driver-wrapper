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

//! Example: an external deadpool pool of `AwsClient` connections.
//!
//! Builds an `AwsPostgresPool` with `AwsPostgresPoolConfig`, then exercises the
//! end-to-end checkout flow against a live cluster:
//!
//! Part 1 — checkout + query: `pool.get()` yields a pooled client; call
//! `AwsClient` methods directly on it via `Deref`/`DerefMut`.
//!
//! Part 2 — return + reuse: drop the checked-out object (it returns to the
//! pool), then check out again. The second checkout reuses the pooled
//! connection and recycle runs `SELECT 1` + `ROLLBACK; DISCARD ALL` on it.
//!
//! Part 3 — concurrent checkouts: borrow several connections at once up to
//! `max_size` and query on each.
//!
//! Run with:
//!   cargo run -p deadpool-aws-postgres --example basic_pool
//!
//! Required env vars:
//!   DB_HOST     – RDS cluster or instance endpoint
//!   DB_USER     – database user
//!   DB_PASSWORD – database password
//!
//! Optional env vars:
//!   DB_PORT       – defaults to 5432
//!   DB_NAME       – defaults to "postgres"
//!   RDS_CA_BUNDLE – path to RDS CA bundle (defaults to the aws-tokio-postgres
//!                   examples bundle)

use std::io::BufReader;
use std::sync::Arc;

use aws_tokio_postgres::{App, AwsGenericClient, PluginError};
use deadpool_aws_postgres::AwsPostgresPoolConfig;
use rustls::ClientConfig;
use rustls::RootCertStore;
use tokio_postgres_rustls::MakeRustlsConnect;

/// Default path to the RDS CA bundle shipped with the aws-tokio-postgres
/// examples (reused here rather than duplicated).
const DEFAULT_RDS_CA_BUNDLE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../aws-tokio-postgres/examples/global-bundle.pem"
);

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
        .filter_level(log::LevelFilter::Info)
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

    // One shared `App` holds the cluster-scoped services; every pooled
    // connection shares it.
    let app = Arc::new(App::new());

    // Build the pool. `max_size` caps live connections; the connection string
    // carries any wrapper properties (e.g. `?wrapperPlugins=...`).
    let pool = AwsPostgresPoolConfig::new(conn_str, tls, app)
        .max_size(4)
        .build()?;
    println!(
        "Built pool (max_size = {}, size = {})",
        pool.status().max_size,
        pool.status().size
    );

    // ── Part 1: checkout + query. ──
    {
        let mut client = pool.get().await.map_err(pool_err)?;
        let one: i32 = client.query_one("SELECT 1", &[]).await?.get(0);
        println!("Part 1 (checkout + query): SELECT 1 -> {one}");
    } // client dropped here → returned to the pool

    // ── Part 2: return + reuse. ──
    // The connection returned above is health-checked and reset on recycle,
    // then handed back out on this checkout.
    {
        let mut client = pool.get().await.map_err(pool_err)?;
        let msgs = client.simple_query("SELECT 1").await?;
        println!(
            "Part 2 (return + reuse): reused a pooled connection, SELECT 1 -> {} message(s), pool size = {}",
            msgs.len(),
            pool.status().size
        );
    }

    // ── Part 3: concurrent checkouts up to max_size. ──
    println!("Part 3 (concurrent checkouts):");
    let mut handles = Vec::new();
    for i in 0..4 {
        let pool = pool.clone();
        handles.push(tokio::spawn(async move {
            let mut client = pool.get().await.map_err(pool_err)?;
            let v: i32 = client.query_one("SELECT 1", &[]).await?.get(0);
            println!("  task {i}: SELECT 1 -> {v}");
            Ok::<(), PluginError>(())
        }));
    }
    for handle in handles {
        handle.await.expect("task should not panic")?;
    }
    println!(
        "Part 3 concurrent: done, final pool size = {}",
        pool.status().size
    );

    Ok(())
}

/// Flatten a deadpool `PoolError<PluginError>` into a `PluginError` for this
/// example's `main` return type. A backend error carries the wrapper error
/// through unchanged; other pool errors (timeout, etc.) become a configuration
/// error with the pool's message.
fn pool_err(e: deadpool::managed::PoolError<PluginError>) -> PluginError {
    match e {
        deadpool::managed::PoolError::Backend(err) => err,
        other => PluginError::configuration(other.to_string()),
    }
}
