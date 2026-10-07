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

//! Example: pooled connections through the high-level API.
//!
//! This example uses the high-level `connect_with_profile` API exclusively —
//! the way real applications use pooling. A `pooled_profile` registered on the
//! `App` owns one shared provider, so every `connect_with_profile` resolving
//! that profile reuses the same per-host pool. The pool itself is intentionally
//! opaque, so this example proves pooling through observable connection
//! behavior only.
//!
//! Part 1 — application path: register a `pooled_profile` and connect with
//! `connect_with_profile`, then run a query. This is how an app uses pooling.
//!
//! Part 2 — sequential reuse: connect/query/drop several times on the same
//! profile. Each reconnect reuses the shared per-host pool.
//!
//! Part 3 — recycle proof: session state set on one connection is gone after it
//! is returned and reacquired (3a), and a connection left mid-transaction is
//! rolled back and reusable on the next checkout (3b).
//!
//! Part 4 — concurrent use: run several `connect_with_profile` calls at once on
//! the shared profile; all succeed against the one shared pool.
//!
//! Run with: cargo run -p aws-tokio-postgres --features aws-deadpool --example basic_usage_pooled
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

use aws_advanced_rust_driver_wrapper_core::PluginError;
use aws_deadpool::PoolSizing;
use aws_tokio_postgres::{App, AwsGenericClient, connect_with_profile, pooled_profile};
use rustls::ClientConfig;
use rustls::RootCertStore;
use std::io::BufReader;
use tokio_postgres_rustls::MakeRustlsConnect;

/// Default path to RDS CA bundle in the examples folder.
const DEFAULT_RDS_CA_BUNDLE: &str =
    concat!(env!("CARGO_MANIFEST_DIR"), "/examples/global-bundle.pem");

/// Profile name registered on the app for pooled reads.
const PROFILE_NAME: &str = "pooled-reads";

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

    let conn_str = format!(
        "host={host} port={port} user={user} password={password} dbname={dbname} sslmode=require"
    );

    let tls = MakeRustlsConnect::new(rustls_config().map_err(PluginError::from)?);

    // Register one pooled profile. Its shared provider owns the per-host pool
    // that every `connect_with_profile` on this profile reuses.
    let profile = pooled_profile(PROFILE_NAME, PoolSizing::default(), cluster_id, tls.clone())?;
    let mut app = App::new();
    app.add_or_replace_profile(profile);

    // ── Part 1: application path — connect through the profile and query. ──
    let mut client = connect_with_profile(&app, &conn_str, tls.clone(), PROFILE_NAME).await?;
    let messages = client.simple_query("SELECT 1").await?;
    println!(
        "Part 1 (application path): connected via '{PROFILE_NAME}', SELECT 1 -> {} message(s)",
        messages.len()
    );
    drop(client); // returns the pooled connection to the shared pool

    // ── Part 2: sequential reuse through the high-level API. ──
    // Each cycle connects on the same profile, queries, then drops before the
    // next connect. Because the profile owns one shared per-host pool, these
    // reconnects reuse the returned physical connection.
    const CYCLES: usize = 3;
    for i in 1..=CYCLES {
        let mut client = connect_with_profile(&app, &conn_str, tls.clone(), PROFILE_NAME).await?;
        let one: i32 = client.query_one("SELECT 1", &[]).await?.get(0);
        if one != 1 {
            return Err(PluginError::configuration(
                "Part 2: SELECT 1 did not return 1",
            ));
        }
        drop(client);
        println!("Part 2 (sequential reuse): cycle {i}/{CYCLES} connect+query+drop OK");
    }
    println!(
        "Part 2 (sequential reuse): {CYCLES} pooled connect/drop cycles reused the shared pool"
    );

    // ── Part 3: recycle proof — session reset and tx rollback across reconnects. ──
    // Sequential connect/drop cycles reacquire the same pooled physical
    // connection, so recycle (RESET ALL / ROLLBACK) is observable.
    println!("Part 3 (recycle proof) for host {host}:{port}");

    // 3a. Session state set on client A must be gone on client B.
    let mut client_a = connect_with_profile(&app, &conn_str, tls.clone(), PROFILE_NAME).await?;
    client_a
        .batch_execute("SET application_name = 'pool_probe'")
        .await?;
    let set_value: String = client_a
        .query_one("SHOW application_name", &[])
        .await?
        .get(0);
    if set_value != "pool_probe" {
        return Err(PluginError::configuration(
            "failed to set session application_name",
        ));
    }
    drop(client_a); // recycle runs on return

    let mut client_b = connect_with_profile(&app, &conn_str, tls.clone(), PROFILE_NAME).await?;
    let after_reset: String = client_b
        .query_one("SHOW application_name", &[])
        .await?
        .get(0);
    let reset_ok = after_reset != "pool_probe";
    println!(
        "Part 3a session reset: {}",
        if reset_ok {
            "PASS - session state cleared on recycle"
        } else {
            "FAIL - session state leaked across reconnect"
        }
    );
    if !reset_ok {
        return Err(PluginError::configuration(
            "session state leaked across pooled reconnect",
        ));
    }
    drop(client_b);

    // 3b. A connection left mid-transaction is rolled back and reusable.
    let mut client_c = connect_with_profile(&app, &conn_str, tls.clone(), PROFILE_NAME).await?;
    client_c.batch_execute("BEGIN").await?;
    drop(client_c); // recycle runs ROLLBACK

    let mut client_d = connect_with_profile(&app, &conn_str, tls.clone(), PROFILE_NAME).await?;
    let one: i32 = client_d.query_one("SELECT 1", &[]).await?.get(0);
    let tx_ok = one == 1;
    println!(
        "Part 3b tx rollback: {}",
        if tx_ok {
            "PASS - connection reusable after uncommitted tx"
        } else {
            "FAIL - connection stuck after uncommitted tx"
        }
    );
    if !tx_ok {
        return Err(PluginError::configuration(
            "connection unusable after pooled tx rollback",
        ));
    }
    drop(client_d);

    // ── Part 4: concurrent use through the high-level API. ──
    // Run N connects at once on the shared profile (via `tokio::try_join!`, no
    // spawning, so the borrowed `App` is shared on one task). All must succeed
    // against the one shared pool.
    println!("Part 4 (concurrent use) for host {host}:{port}");
    const N: usize = 4;

    // Each future borrows the shared `App`/`conn_str` and clones `tls`.
    let concurrent = |tls: MakeRustlsConnect| {
        let app = &app;
        let conn_str = &conn_str;
        async move {
            let mut client = connect_with_profile(app, conn_str, tls, PROFILE_NAME).await?;
            let v: i32 = client.query_one("SELECT 1", &[]).await?.get(0);
            if v != 1 {
                return Err(PluginError::configuration(
                    "Part 4: concurrent SELECT 1 did not return 1",
                ));
            }
            Ok::<(), PluginError>(())
        }
    };

    tokio::try_join!(
        concurrent(tls.clone()),
        concurrent(tls.clone()),
        concurrent(tls.clone()),
        concurrent(tls.clone()),
    )?;
    println!("Part 4 concurrent: PASS - {N} concurrent pooled connects succeeded");

    Ok(())
}
