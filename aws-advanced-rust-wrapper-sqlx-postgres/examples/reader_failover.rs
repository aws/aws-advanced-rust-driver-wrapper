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

//! Example: strict_reader failover using aws-advanced-rust-wrapper-sqlx-postgres.
//!
//! Connects to an Aurora PostgreSQL cluster through the failover plugin in
//! `strict_reader` mode, then waits for you to make the current reader
//! unavailable and reacts to the outcome. In `strict_reader` mode the plugin
//! always reconnects to a reader, so after recovery the connection lands on a
//! (possibly different) reader instance, never the writer.
//!
//! Point `DB_HOST` at the cluster *reader* endpoint so the initial connection
//! opens against a reader. The failover is triggered out of band so the example
//! needs no AWS SDK dependency. You can force the current reader to drop its
//! connection by rebooting that reader instance from another terminal:
//!
//! ```sh
//! aws rds reboot-db-instance --db-instance-identifier <current-reader-instance-id>
//! ```
//!
//! The example prints the instance it is connected to on startup, so use that
//! id as `<current-reader-instance-id>`.
//!
//! At the sqlx boundary a failover outcome arrives as a `sqlx::Error`. Use
//! [`as_failover_error`] to recover the typed `FailoverError` and branch on it:
//!   - `Success`                 → connection is valid on a new reader; retry the operation.
//!   - `TransactionStateUnknown` → connection is valid; restart the whole transaction.
//!   - `Failed`                  → connection is dead; open a new one.
//!
//! Run with: cargo run -p aws-advanced-rust-wrapper-sqlx-postgres --example reader_failover
//!
//! Required env vars:
//!   DB_HOST     – Aurora cluster *reader* endpoint
//!   DB_USER     – database user
//!   DB_PASSWORD – database password
//!
//! Optional env vars:
//!   DB_PORT     – defaults to 5432
//!   DB_NAME     – defaults to "postgres"

use std::time::Duration;

use aws_advanced_rust_wrapper_sqlx_postgres::{
    App, AwsPgConnection, FailoverError, as_failover_error,
};
use sqlx::Row;

/// Returns the server id of the instance currently serving this connection.
const WHOAMI_QUERY: &str = "SELECT aurora_db_instance_identifier() AS id";

/// Reads the current instance id so we can observe the reader change across failover.
async fn current_instance(conn: &mut AwsPgConnection) -> Result<String, sqlx::Error> {
    let row = sqlx::query(WHOAMI_QUERY).fetch_one(conn).await?;
    Ok(row.get("id"))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    dotenvy::dotenv().ok();

    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Info)
        .init();

    let host = std::env::var("DB_HOST").expect("DB_HOST must be set");
    let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".to_string());
    let user = std::env::var("DB_USER").expect("DB_USER must be set");
    let password = std::env::var("DB_PASSWORD").expect("DB_PASSWORD must be set");
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "postgres".to_string());

    // wrapper_plugins=failover + failover_mode=strict_reader: always reconnect to a reader.
    let url = format!(
        "postgres://{user}:{password}@{host}:{port}/{dbname}\
         ?sslmode=require&wrapper_plugins=failover&failover_mode=strict_reader"
    );

    let app = App::new();
    let mut conn = AwsPgConnection::connect(&app, &url).await?;

    let before = current_instance(&mut conn).await?;
    println!("Connected to reader instance: {before}");
    println!(
        "Now make this reader unavailable from another terminal, e.g.:\n    \
         aws rds reboot-db-instance --db-instance-identifier {before}"
    );

    // Keep querying the connection. When the current reader goes away the server
    // severs the connection, which surfaces as an error. The failover plugin
    // reacts by failing over to another reader. At the sqlx boundary the outcome
    // is a `sqlx::Error`; `as_failover_error` recovers the typed `FailoverError`.
    println!("Querying the connection until failover takes effect...");
    loop {
        match current_instance(&mut conn).await {
            Ok(instance) if instance == before => {
                // Still on the original reader; it hasn't been severed yet.
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            Ok(after) => {
                println!("Connection moved without an error: {before} -> {after}");
                break;
            }
            Err(e) => match as_failover_error(&e) {
                Some(FailoverError::Success { .. }) => {
                    println!("Failover succeeded. Retrying the operation.");
                    let after = current_instance(&mut conn).await?;
                    println!("Before failover: {before}; after failover: {after}");
                    break;
                }
                Some(FailoverError::TransactionStateUnknown { .. }) => {
                    println!(
                        "Failover succeeded mid-transaction; the transaction outcome is \
                         unknown. Restart the transaction."
                    );
                    let after = current_instance(&mut conn).await?;
                    println!("Before failover: {before}; after failover: {after}");
                    break;
                }
                Some(FailoverError::Failed { cause }) => {
                    println!(
                        "Failover failed ({cause}); the connection is dead. Opening a new one."
                    );
                    conn = AwsPgConnection::connect(&app, &url).await?;
                    let after = current_instance(&mut conn).await?;
                    println!("Before failover: {before}; after failover: {after}");
                    break;
                }
                Some(other) => {
                    println!(
                        "Failover reported an unrecognised outcome ({other}); surfacing the error."
                    );
                    return Err(e.into());
                }
                None => return Err(e.into()),
            },
        }
    }

    println!("Done.");
    Ok(())
}
