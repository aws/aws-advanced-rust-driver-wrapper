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

//! Example for debugging result interception in the execute pipeline.
//!
//! This demonstrates that `query_as::<Struct>().fetch_one(&mut conn)` DOES flow
//! through our Executor impl. The call chain is:
//!
//!   QueryAs::fetch_one
//!     → QueryAs::fetch_optional
//!       → executor.fetch_optional(self.inner)   ← OUR Executor::fetch_optional
//!         → container.execute(...)              ← plugin chain runs here
//!           → driver returns PgRow             ← [INTERCEPTION POINT]
//!       ← PgRow returned to QueryAs
//!       → O::from_row(&row)                    ← FromRow decodes AFTER we return
//!     ← User struct returned
//!
//! BREAKPOINT GUIDE:
//!   [BP1] aws-sqlx-postgres/src/connection/mod.rs → Executor::fetch_optional
//!         This is where the query enters our code. Set breakpoint on the
//!         `self.container.execute(...)` call.
//!
//!   [BP2] aws-advanced-rust-wrapper-core/src/plugin_manager.rs → execute_inner
//!         This is the plugin chain. Each plugin's execute() is called here.
//!
//!   [BP3] aws-sqlx-postgres/src/connection/mod.rs → Executor::fetch_optional
//!         AFTER container.execute returns. The PgRow is in our hands here.
//!         This is where WrapperRow transformation would be inserted.
//!         The row has NOT been decoded into a struct yet.
//!
//!   [BP4] After fetch_one returns — the struct is fully decoded.
//!
//! Run with: cargo run -p aws-sqlx-postgres --example result_interception_debug
//! Set DATABASE_URL for PostgreSQL (e.g. postgres://user:pass@host:5432/db)

use aws_sqlx_postgres::AwsPgConnection;
use sqlx::Row;

/// A struct that sqlx will decode from the row via FromRow.
/// In a real encryption scenario, `secret` would be stored encrypted in the DB.
#[derive(Debug, sqlx::FromRow)]
struct SampleRecord {
    num: i32,
    greeting: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();

    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:MyPasswordIsWeak!1@database-1.cluster-c5sg2o0ks7p7.us-east-1.rds.amazonaws.com/postgres?sslmode=require".to_string());

    let mut conn = AwsPgConnection::connect(&url).await?;

    // =========================================================================
    // Case 1: query_as with fetch_one — struct decoding
    // =========================================================================
    println!("=== query_as::<SampleRecord>().fetch_one() ===");
    println!("  Flow: QueryAs::fetch_one → QueryAs::fetch_optional");
    println!("         → OUR Executor::fetch_optional (plugin chain runs)");
    println!("         → PgRow returned to us [INTERCEPTION POINT]");
    println!("         → FromRow::from_row(&row) decodes into SampleRecord");
    println!();

    // [BP4] Set breakpoint here. When this line completes, `record` is a fully
    // decoded SampleRecord. But internally, the PgRow passed through our
    // Executor::fetch_optional BEFORE FromRow decoded it.
    let record: SampleRecord =
        sqlx::query_as("SELECT 1 as num, 'hello' as greeting")
            .fetch_one(&mut conn) // ← Step into this to hit [BP1]
            .await?;

    println!("  Result: {:?}", record);

    // =========================================================================
    // Case 2: query_as with fetch_all — multiple struct decoding
    // =========================================================================
    println!("\n=== query_as::<SampleRecord>().fetch_all() ===");

    let records: Vec<SampleRecord> = sqlx::query_as(
        "SELECT x as num, 'row_' || x::text as greeting FROM generate_series(1, 3) x",
    )
    .fetch_all(&mut conn)
    .await?;

    for r in &records {
        println!("  {:?}", r);
    }

    // =========================================================================
    // Case 3: Plain query (no struct) — raw Row access
    // =========================================================================
    println!("\n=== query().fetch_one() — raw PgRow ===");

    let row = sqlx::query("SELECT 42 as answer")
        .fetch_one(&mut conn)
        .await?;

    let answer: i32 = row.get("answer");
    println!("  answer={}", answer);

    // =========================================================================
    // Case 4: query_as inside a transaction
    // =========================================================================
    println!("\n=== query_as inside transaction ===");

    let mut tx = conn.begin().await?;

    let tx_record: SampleRecord =
        sqlx::query_as("SELECT 99 as num, 'in_tx' as greeting")
            .fetch_one(&mut tx)
            .await?;

    println!("  {:?}", tx_record);
    tx.commit().await?;

    // =========================================================================
    // Summary
    // =========================================================================
    println!("\n=== Interception Summary ===");
    println!("All query_as/fetch_one calls flow through our Executor impl.");
    println!("The PgRow is in our hands BEFORE FromRow::from_row() decodes it.");
    println!();
    println!("To add result transformation (e.g., decryption):");
    println!("  1. In Executor::fetch_optional, after container.execute returns the PgRow");
    println!("  2. Transform the row bytes (decrypt columns)");
    println!("  3. Return the modified PgRow — FromRow will decode the decrypted values");
    println!();
    println!("Breakpoint locations:");
    println!("  [BP1] aws-sqlx-postgres/src/connection/mod.rs → Executor::fetch_optional");
    println!("  [BP2] aws-advanced-rust-wrapper-core/src/plugin_manager.rs → execute_inner");
    println!("  [BP3] Same as BP1, but AFTER container.execute() returns");
    println!("  [BP4] This example, after .fetch_one().await? completes");

    Ok(())
}
