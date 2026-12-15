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

//! Example: checkout, reuse, and concurrent use of a deadpool pool of
//! `AwsClient` connections.
//!
//! Run with:
//!   cargo run -p aws-advanced-rust-wrapper-deadpool-tokio-postgres --example basic_pool
//!
//! Required env vars:
//!   DB_HOST     - RDS cluster or instance endpoint
//!   DB_USER     - database user
//!   DB_PASSWORD - database password
//!
//! Optional env vars:
//!   DB_PORT       - defaults to 5432
//!   DB_NAME       - defaults to "postgres"
//!   RDS_CA_BUNDLE - path to RDS CA bundle (defaults to the aws-advanced-rust-wrapper-tokio-postgres
//!                   examples bundle)

use std::io::BufReader;
use std::sync::Arc;

use aws_advanced_rust_wrapper_deadpool_tokio_postgres::AwsPostgresPoolConfig;
use aws_advanced_rust_wrapper_tokio_postgres::{App, AwsGenericClient, Error};
use rustls::ClientConfig;
use rustls::RootCertStore;
use rustls::crypto::aws_lc_rs;
use tokio_postgres_rustls::MakeRustlsConnect;

const DEFAULT_RDS_CA_BUNDLE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../aws-advanced-rust-wrapper-tokio-postgres/examples/global-bundle.pem"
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

    let tls = MakeRustlsConnect::new(rustls_config().map_err(Error::from)?);

    // Every pooled connection shares the one `App`.
    let app = Arc::new(App::new());

    let pool = AwsPostgresPoolConfig::new(conn_str, tls, app)
        .max_size(4)
        .build()?;
    println!(
        "Built pool (max_size = {}, size = {})",
        pool.status().max_size,
        pool.status().size
    );

    {
        let mut client = pool.get().await.map_err(pool_err)?;
        let one: i32 = client.query_one("SELECT 1", &[]).await?.get(0);
        println!("Part 1 (checkout + query): SELECT 1 -> {one}");
    } // client dropped here -> returned to the pool

    {
        let mut client = pool.get().await.map_err(pool_err)?;
        let msgs = client.simple_query("SELECT 1").await?;
        println!(
            "Part 2 (return + reuse): reused a pooled connection, SELECT 1 -> {} message(s), pool size = {}",
            msgs.len(),
            pool.status().size
        );
    }

    println!("Part 3 (concurrent checkouts):");
    let mut handles = Vec::new();
    for i in 0..4 {
        let pool = pool.clone();
        handles.push(tokio::spawn(async move {
            let mut client = pool.get().await.map_err(pool_err)?;
            let v: i32 = client.query_one("SELECT 1", &[]).await?.get(0);
            println!("  task {i}: SELECT 1 -> {v}");
            Ok::<(), Error>(())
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

/// Unwrap backend errors; report other pool errors (such as a timeout) as a
/// configuration error.
fn pool_err(e: deadpool::managed::PoolError<Error>) -> Error {
    match e {
        deadpool::managed::PoolError::Backend(err) => err,
        other => Error::configuration(other.to_string()),
    }
}
