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
//! checkout, so the transaction guard's in-transaction gating works exactly as it
//! does on a direct connection. This example proves the full lifecycle end-to-end:
//!
//! 1. Connect through a `pooled_profile` (every connection shares per-host pools).
//! 2. `begin()` a transaction, run statements inside it, and `commit()`.
//! 3. Re-read outside the transaction to confirm the committed row is visible.
//! 4. `begin()` again, write, then `rollback()`, and confirm the row is gone.
//!
//! If pooled connections did not track transaction state, step 2's first
//! statement would fail with "transaction is not active".
//!
//! Run with: cargo run -p aws-advanced-rust-wrapper-sqlx-postgres --features deadpool-internal-pooling --example pooled_transaction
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

use aws_advanced_rust_wrapper_deadpool_internal_pooling::PoolSizing;
use aws_advanced_rust_wrapper_sqlx_postgres::{App, AwsPgConnection, pooled_profile};

/// Profile name registered on the app for pooled transactions.
const PROFILE_NAME: &str = "pooled-tx";

/// A temporary table unique to this run so it never collides with real data.
const TABLE: &str = "aws_wrapper_pooled_tx_demo";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    dotenvy::dotenv()?;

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

    let url = format!("postgres://{user}:{password}@{host}:{port}/{dbname}?sslmode=require");

    // Register a pooled profile so every connection resolving it shares the same
    // per-host pools. The transaction API is identical to the non-pooled path.
    let profile = pooled_profile(PROFILE_NAME, PoolSizing::default(), cluster_id)?;
    let mut app = App::new();
    app.add_or_replace_profile(profile);

    let mut conn = AwsPgConnection::connect_with_profile(&app, &url, PROFILE_NAME).await?;

    // Fresh table for the demo.
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {TABLE}")))
        .execute(&mut conn)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE {TABLE} (id INT PRIMARY KEY, label TEXT)"
    )))
    .execute(&mut conn)
    .await?;
    println!("Prepared table {TABLE}");

    // ── Committed transaction ────────────────────────────────────────────────
    // begin → statements inside the tx → commit. The INSERT below only succeeds
    // because the pooled connection reports its state as Active.
    {
        let mut txn = conn.begin().await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {TABLE} (id, label) VALUES ($1, $2)"
        )))
        .bind(1_i32)
        .bind("committed")
        .execute(&mut txn)
        .await?;
        println!("In-transaction INSERT executed");
        txn.commit().await?;
        println!("Committed");
    }

    let committed: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {TABLE} WHERE id = $1"
    )))
    .bind(1_i32)
    .fetch_one(&mut conn)
    .await?;
    let committed_visible = committed == 1;
    println!("After commit, id=1 present: {committed_visible}");

    // ── Rolled-back transaction ──────────────────────────────────────────────
    // begin → write → rollback. The write must not survive.
    {
        let mut txn = conn.begin().await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {TABLE} (id, label) VALUES ($1, $2)"
        )))
        .bind(2_i32)
        .bind("rolled-back")
        .execute(&mut txn)
        .await?;
        txn.rollback().await?;
        println!("Rolled back");
    }

    let rolled_back: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {TABLE} WHERE id = $1"
    )))
    .bind(2_i32)
    .fetch_one(&mut conn)
    .await?;
    let rollback_gone = rolled_back == 0;
    println!("After rollback, id=2 absent: {rollback_gone}");

    // Cleanup.
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {TABLE}")))
        .execute(&mut conn)
        .await?;

    if committed_visible && rollback_gone {
        println!("POOLED TRANSACTIONS CONFIRMED: commit persisted and rollback discarded.");
        Ok(())
    } else {
        Err(
            "pooled transaction validation failed: commit/rollback did not behave as expected"
                .into(),
        )
    }
}
