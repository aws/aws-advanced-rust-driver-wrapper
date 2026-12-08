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

//! Federated Authentication Plugin example.
//!
//! Run with: cargo run -p aws-advanced-rust-wrapper-sqlx-postgres --features federated-auth --example aws_federated_auth
//!
//! That is the in-repo invocation. In your own project the plugin is a Cargo
//! feature on the wrapper crate you already depend on — you never build or edit
//! the wrapper's own manifest:
//!
//! ```toml
//! [dependencies]
//! aws-advanced-rust-wrapper-sqlx-postgres = { version = "...", features = ["federated-auth"] }
//! ```
//!
//! Without the feature the plugin code still resolves: the connection fails with
//! an error naming the feature to enable, rather than reporting an unknown code.

use aws_advanced_rust_wrapper_sqlx_postgres::{App, AwsPgConnection};
use sqlx::Row;

/// Replace the endpoint and every placeholder below with your own values.
///
/// Credentials live in the query string here, which is form-decoded: percent-encode
/// any `&`, `#`, `=` or `+` in a real `idp_password`, or it will be truncated or
/// mangled (`+` decodes to a space). `%40` for the `@` in `idp_username` is shown for
/// the same reason, though `@` itself is legal in a query.
const CONNECTION_URL: &str = concat!(
    "postgres://db-identifier.cluster-XYZ.us-east-2.rds.amazonaws.com:5432/postgres",
    "?wrapper_plugins=federated_auth",
    "&idp_endpoint=ec2amaz-ab3cdef.example.com",
    "&iam_role_arn=arn:aws:iam::123456789012:role/adfs_example_iam_role",
    "&iam_idp_arn=arn:aws:iam::123456789012:saml-provider/adfs_example",
    "&iam_region=us-east-2",
    "&idp_username=someFederatedUsername%40example.com",
    "&idp_password=somePassword",
    "&db_user=someIamUser",
    "&sslmode=require",
);

/// The instance serving this connection, and whether it is the writer.
const INSTANCE_QUERY: &str = concat!(
    "SELECT pg_catalog.aurora_db_instance_identifier(), ",
    "CASE WHEN pg_catalog.pg_is_in_recovery() THEN 'reader' ELSE 'writer' END",
);

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();

    let app = App::new();
    let mut conn = AwsPgConnection::connect(&app, CONNECTION_URL).await?;

    let row = sqlx::query(INSTANCE_QUERY).fetch_one(&mut conn).await?;
    let instance: String = row.get(0);
    let role: String = row.get(1);
    println!("connected to {instance} ({role})");

    Ok(())
}
