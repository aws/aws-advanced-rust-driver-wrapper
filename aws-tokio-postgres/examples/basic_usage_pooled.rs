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

//! Example: demonstrate that the deadpool provider actually REUSES connections.
//!
//! Unlike a plain connect+query (which would look identical with or without a
//! pool), this drives the pooled provider's per-host checkout directly and reads
//! the pool's `Status` before/after each step, proving reuse:
//!
//! 1. First checkout of a host opens one physical connection (size 1, idle 0).
//! 2. Dropping the connection returns it to the pool (size 1, idle 1).
//! 3. A second checkout of the SAME host reuses that connection (size stays 1).
//!
//! If pooling were not happening, step 3 would open a second connection (size 2).
//!
//! Run with: cargo run -p aws-tokio-postgres --example basic_usage_pooled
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

use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, ConnectionProvider, HostRole, HostSpec, PluginError, Properties,
};
use aws_deadpool::{DeadpoolConnectionProvider, PoolSizing};
use aws_tokio_postgres::TokioDriverDialect;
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

/// Print the pool's status for `host` (or note that no pool exists yet).
fn print_status<D>(label: &str, provider: &DeadpoolConnectionProvider<D>, host: &HostSpec)
where
    D: aws_advanced_rust_driver_wrapper_core::PooledDialect + Clone + 'static,
{
    match provider.pool_status(host) {
        Some(s) => println!(
            "  {label}: size={} idle={} checked_out={}",
            s.size,
            s.available,
            s.size - s.available
        ),
        None => println!("  {label}: (no pool yet)"),
    }
}

#[tokio::main]
async fn main() -> Result<(), PluginError> {
    dotenvy::dotenv().ok();

    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Info)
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

    let tls = MakeRustlsConnect::new(rustls_config().map_err(PluginError::from)?);

    // Build the pooled provider directly so we can observe per-host pool state.
    let dialect = TokioDriverDialect::new(tls);
    let provider = DeadpoolConnectionProvider::new(dialect, PoolSizing::default(), cluster_id);

    // The host to pool, plus the props the raw connect needs (user/password/db).
    let host_spec = HostSpec::new(String::new(), host.clone(), port, HostRole::Reader, 0);
    let mut props = Properties::new();
    props.set("host", host.as_str());
    props.set("port", port.to_string());
    props.set("user", user);
    props.set("password", password);
    props.set("database", dbname);

    println!("Demonstrating connection reuse for host {host}:{port}");
    print_status("before any checkout", &provider, &host_spec);

    // 1. First checkout: opens one physical connection.
    let mut conn1 = provider.connect(&host_spec, &props).await?;
    let rows = conn1
        .inner_mut()
        .simple_query("SELECT 1")
        .await
        .map_err(aws_advanced_rust_driver_wrapper_core::PluginError::driver)?;
    println!("first checkout ran SELECT 1 -> {} message(s)", rows.len());
    print_status("after first checkout (held)", &provider, &host_spec);

    // 2. Drop it: RAII returns the connection to the pool (now idle).
    drop(conn1);
    print_status("after drop (returned)", &provider, &host_spec);

    // 3. Second checkout of the SAME host: reuses the idle connection.
    //    If pooling were not working, size would grow to 2 here.
    let conn2 = provider.connect(&host_spec, &props).await?;
    print_status("after second checkout (held)", &provider, &host_spec);

    let reused = provider
        .pool_status(&host_spec)
        .map(|s| s.size == 1)
        .unwrap_or(false);
    if reused {
        println!("REUSE CONFIRMED: second checkout reused the pooled connection (size stayed 1).");
    } else {
        println!("WARNING: pool size grew — connection was not reused.");
    }

    drop(conn2);
    Ok(())
}
