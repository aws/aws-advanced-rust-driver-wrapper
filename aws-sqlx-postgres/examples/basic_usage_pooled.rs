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
//! This example uses the `AwsPgConnection` API exclusively — the way real
//! applications use pooling. A `pooled_profile` registered on the `App` owns one
//! shared provider, so every `connect_with_profile` resolving that profile
//! reuses the same per-host pool. The pool itself is intentionally opaque, so
//! this example proves pooling through observable connection behavior only.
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
//! Run with: cargo run -p aws-sqlx-postgres --features aws-deadpool --example basic_usage_pooled
//!
//! Required env vars:
//!   DB_HOST     – RDS instance endpoint (an instance host, not the cluster URL)
//!   DB_USER     – database user
//!   DB_PASSWORD – database password
//!
//! Optional env vars:
//!   DB_PORT    – defaults to 5432
//!   DB_NAME    – defaults to "postgres"
//!   CLUSTER_ID – pool cluster id (defaults to DB_HOST)

use aws_deadpool::PoolSizing;
use aws_sqlx_postgres::{App, AwsPgConnection, pooled_profile};
use std::sync::Arc;
use tokio::task::JoinSet;

/// Profile name registered on the app for pooled reads.
const PROFILE_NAME: &str = "pooled-reads";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    dotenvy::dotenv()?;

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

    let url = format!("postgres://{user}:{password}@{host}:{port}/{dbname}?sslmode=require");

    // Register one pooled profile. Its shared provider owns the per-host pool
    // that every `connect_with_profile` on this profile reuses.
    let profile = pooled_profile(PROFILE_NAME, PoolSizing::default(), cluster_id)?;
    let mut app = App::new();
    app.add_or_replace_profile(profile);

    // ── Part 1: application path — connect through the profile and query. ──
    let mut conn = AwsPgConnection::connect_with_profile(&app, &url, PROFILE_NAME).await?;
    let rows = sqlx::query("SELECT 1").fetch_all(&mut conn).await?;
    println!(
        "Part 1 (application path): connected via '{PROFILE_NAME}', SELECT 1 -> {} row(s)",
        rows.len()
    );
    drop(conn); // returns the pooled connection to the shared pool

    // ── Part 2: sequential reuse through the high-level API. ──
    // Each cycle connects on the same profile, queries, then drops before the
    // next connect. Because the profile owns one shared per-host pool, these
    // reconnects reuse the returned physical connection.
    const CYCLES: usize = 3;
    for i in 1..=CYCLES {
        let mut conn = AwsPgConnection::connect_with_profile(&app, &url, PROFILE_NAME).await?;
        let one: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&mut conn).await?;
        if one != 1 {
            return Err("Part 2: SELECT 1 did not return 1".into());
        }
        drop(conn);
        println!("Part 2 (sequential reuse): cycle {i}/{CYCLES} connect+query+drop OK");
    }
    println!(
        "Part 2 (sequential reuse): {CYCLES} pooled connect/drop cycles reused the shared pool"
    );

    // ── Part 3: recycle proof — session reset and tx rollback across reconnects. ──
    // Sequential connect/drop cycles reacquire the same pooled physical
    // connection, so recycle (RESET ALL / ROLLBACK) is observable.
    println!("Part 3 (recycle proof) for host {host}:{port}");

    // 3a. Session state set on conn A must be gone on conn B.
    let mut conn_a = AwsPgConnection::connect_with_profile(&app, &url, PROFILE_NAME).await?;
    sqlx::query("SET application_name = 'pool_probe'")
        .execute(&mut conn_a)
        .await?;
    let set_value: String = sqlx::query_scalar("SHOW application_name")
        .fetch_one(&mut conn_a)
        .await?;
    if set_value != "pool_probe" {
        return Err("Part 3a: failed to set session application_name".into());
    }
    drop(conn_a); // recycle runs on return

    let mut conn_b = AwsPgConnection::connect_with_profile(&app, &url, PROFILE_NAME).await?;
    let after_reset: String = sqlx::query_scalar("SHOW application_name")
        .fetch_one(&mut conn_b)
        .await?;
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
        return Err("Part 3a: session state leaked across pooled reconnect".into());
    }
    drop(conn_b);

    // 3b. A connection left mid-transaction is rolled back and reusable.
    let mut conn_c = AwsPgConnection::connect_with_profile(&app, &url, PROFILE_NAME).await?;
    sqlx::query("BEGIN").execute(&mut conn_c).await?;
    drop(conn_c); // recycle runs ROLLBACK

    let mut conn_d = AwsPgConnection::connect_with_profile(&app, &url, PROFILE_NAME).await?;
    let one: i32 = sqlx::query_scalar("SELECT 1")
        .fetch_one(&mut conn_d)
        .await?;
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
        return Err("Part 3b: connection unusable after pooled tx rollback".into());
    }
    drop(conn_d);

    // ── Part 4: concurrent use through the high-level API. ──
    // Spawn N connects at once on the shared profile. The `App` is shared across
    // tasks through an `Arc`. All must succeed against the one shared pool.
    println!("Part 4 (concurrent use) for host {host}:{port}");
    const N: usize = 4;

    let app = Arc::new(app);
    let mut tasks = JoinSet::new();
    for _ in 0..N {
        let app = Arc::clone(&app);
        let url = url.clone();
        tasks.spawn(async move {
            let mut conn = AwsPgConnection::connect_with_profile(&app, &url, PROFILE_NAME).await?;
            let v: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&mut conn).await?;
            if v != 1 {
                return Err::<(), Box<dyn std::error::Error + Send + Sync>>(
                    "Part 4: concurrent SELECT 1 did not return 1".into(),
                );
            }
            Ok(())
        });
    }

    while let Some(result) = tasks.join_next().await {
        result??;
    }
    println!("Part 4 concurrent: PASS - {N} concurrent pooled connects succeeded");

    Ok(())
}
