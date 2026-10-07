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

//! Example: strict-writer failover using aws-sqlx-postgres.
//!
//! Connects to an Aurora PostgreSQL cluster through the failover plugin in
//! `strict-writer` mode, triggers a cluster failover with the RDS API
//! (`FailoverDBCluster`), and reacts to the failover outcome.
//!
//! At the sqlx boundary a failover outcome arrives as a `sqlx::Error`. Use
//! [`as_failover_error`] to recover the typed `FailoverError` and branch on it:
//!   - `Success`                 → connection is valid on a new host; retry the operation.
//!   - `TransactionStateUnknown` → connection is valid; restart the whole transaction.
//!   - `Failed`                  → connection is dead; open a new one.
//!
//! Run with: cargo run -p aws-sqlx-postgres --example failover
//!
//! Required env vars:
//!   DB_HOST            – Aurora cluster (writer) endpoint
//!   DB_USER            – database user
//!   DB_PASSWORD        – database password
//!   DB_CLUSTER_ID      – RDS cluster identifier to fail over (e.g. "my-aurora-cluster")
//!   AWS_REGION         – region the cluster lives in (e.g. "us-east-1")
//!
//! Optional env vars:
//!   DB_PORT            – defaults to 5432
//!   DB_NAME            – defaults to "postgres"
//!
//! AWS credentials are resolved from the default provider chain (environment,
//! profile, SSO, instance metadata, ...), the same way the AWS CLI resolves them.

use std::time::Duration;

use aws_sqlx_postgres::{App, AwsPgConnection, FailoverError, as_failover_error};
use sqlx::Row;

/// Returns the server id of the instance currently serving this connection.
const WHOAMI_QUERY: &str = "SELECT aurora_db_instance_identifier() AS id";

/// Reads the current instance id so we can observe the writer change across failover.
async fn current_instance(conn: &mut AwsPgConnection) -> Result<String, sqlx::Error> {
    let row = sqlx::query(WHOAMI_QUERY).fetch_one(conn).await?;
    Ok(row.get("id"))
}

/// Triggers an Aurora failover via the RDS control plane and waits for the
/// cluster to report it is failing over.
async fn trigger_failover(
    cluster_id: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
    let rds = aws_sdk_rds::Client::new(&config);

    println!("Requesting FailoverDBCluster for cluster '{cluster_id}'...");
    rds.failover_db_cluster()
        .db_cluster_identifier(cluster_id)
        .send()
        .await?;
    println!("FailoverDBCluster request accepted.");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let resp = rds
            .describe_db_clusters()
            .db_cluster_identifier(cluster_id)
            .send()
            .await?;
        let status = resp
            .db_clusters()
            .first()
            .and_then(|c| c.status())
            .unwrap_or("unknown")
            .to_string();

        if status.eq_ignore_ascii_case("failing-over") {
            println!("Cluster is now failing over.");
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            println!("Cluster status is '{status}'; proceeding to exercise the connection.");
            return Ok(());
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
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
    let cluster_id = std::env::var("DB_CLUSTER_ID").expect("DB_CLUSTER_ID must be set");

    // wrapperPlugins=failover + failoverMode=strict-writer: always reconnect to the writer.
    let url = format!(
        "postgres://{user}:{password}@{host}:{port}/{dbname}\
         ?sslmode=require&wrapperPlugins=failover&failoverMode=strict-writer"
    );

    let app = App::new();
    let mut conn = AwsPgConnection::connect(&app, &url).await?;

    let before = current_instance(&mut conn).await?;
    println!("Connected to writer instance: {before}");

    trigger_failover(&cluster_id).await?;

    // Keep querying the connection. On a clean Aurora failover the old writer's
    // connection stays usable until the server severs it (around the time the
    // failover completes). That severance surfaces as an error, which the
    // failover plugin reacts to by failing over to the new writer. At the sqlx
    // boundary the outcome is a `sqlx::Error`; `as_failover_error` recovers the
    // typed `FailoverError`.
    println!("Querying the connection until failover takes effect...");
    loop {
        match current_instance(&mut conn).await {
            Ok(instance) if instance == before => {
                // Still on the old writer; failover hasn't severed it yet.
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
                    println!("Failover failed ({cause}); the connection is dead. Opening a new one.");
                    conn = AwsPgConnection::connect(&app, &url).await?;
                    let after = current_instance(&mut conn).await?;
                    println!("Before failover: {before}; after failover: {after}");
                    break;
                }
                None => return Err(e.into()),
            },
        }
    }

    println!("Done.");
    Ok(())
}
