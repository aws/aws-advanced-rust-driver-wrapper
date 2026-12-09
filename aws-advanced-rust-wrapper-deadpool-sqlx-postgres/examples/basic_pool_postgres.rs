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

//! Example: checkout, sequential reuse, and concurrent use of a deadpool pool
//! of `AwsPgConnection`.
//!
//! Run with: cargo run -p aws-advanced-rust-wrapper-deadpool-sqlx-postgres --example basic_pool_postgres
//!
//! Required env vars:
//!   DB_HOST     - RDS cluster endpoint
//!   DB_USER     - database user
//!   DB_PASSWORD - database password
//!
//! Optional env vars:
//!   DB_PORT - defaults to 5432
//!   DB_NAME - defaults to "postgres"

use std::sync::Arc;

use aws_advanced_rust_wrapper_deadpool_sqlx_postgres::AwsSqlxPgPoolConfig;
use aws_advanced_rust_wrapper_sqlx_postgres::App;
use tokio::task::JoinSet;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    dotenvy::dotenv()?;

    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();

    let host = std::env::var("DB_HOST").expect("DB_HOST must be set");
    let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".to_string());
    let user = std::env::var("DB_USER").expect("DB_USER must be set");
    let password = std::env::var("DB_PASSWORD").expect("DB_PASSWORD must be set");
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "postgres".to_string());

    let url = format!("postgres://{user}:{password}@{host}:{port}/{dbname}?sslmode=require");

    // Every pooled connection shares the one `App`.
    let app = Arc::new(App::new());
    let pool = AwsSqlxPgPoolConfig::new(url, app).max_size(4).build()?;

    {
        let mut conn = pool.get().await?;
        // Postgres types the literal `1` as INT4.
        let one: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&mut *conn).await?;
        println!("Part 1 (checkout): SELECT 1 -> {one}");
    } // dropped here, returned to the pool

    const CYCLES: usize = 3;
    for i in 1..=CYCLES {
        let mut conn = pool.get().await?;
        let one: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&mut *conn).await?;
        if one != 1 {
            return Err("Part 2: SELECT 1 did not return 1".into());
        }
        println!("Part 2 (sequential reuse): cycle {i}/{CYCLES} checkout+query+drop OK");
    }

    // Cloning the pool is cheap; clones share the same connections.
    const N: usize = 4;
    let mut tasks = JoinSet::new();
    for _ in 0..N {
        let pool = pool.clone();
        tasks.spawn(async move {
            let mut conn = pool.get().await?;
            let v: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&mut *conn).await?;
            if v != 1 {
                return Err::<(), Box<dyn std::error::Error + Send + Sync>>(
                    "Part 3: concurrent SELECT 1 did not return 1".into(),
                );
            }
            Ok(())
        });
    }
    while let Some(result) = tasks.join_next().await {
        result??;
    }
    println!("Part 3 (concurrent use): {N} concurrent checkouts succeeded");

    Ok(())
}
