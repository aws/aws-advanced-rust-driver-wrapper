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

#![forbid(unsafe_code)]

//! Example: client-side column encryption with KMS.
//!
//! Provisions the encryption metadata over a plain connection (no plugin),
//! then opens a wrapper client with the `kmsEncryption` plugin and shows a
//! value written through the wrapper coming back decrypted, while the same
//! column read over a plain connection is ciphertext at rest.
//!
//! Run with: cargo run -p aws-tokio-postgres --example kms_encryption --features kms
//!
//! Required env vars:
//!   DB_HOST         – RDS writer endpoint
//!   DB_USER         – database user
//!   DB_PASSWORD     – database password
//!   AWS_KMS_KEY_ARN – ARN of a symmetric encrypt/decrypt KMS key
//!
//! Optional env vars:
//!   DB_PORT       – defaults to 5432
//!   DB_NAME       – defaults to "postgres"
//!   AWS_REGION    – KMS region, defaults to "us-east-1"
//!   RDS_CA_BUNDLE – path to RDS CA bundle (defaults to examples/global-bundle.pem)
//!
//! AWS credentials are read from the standard SDK credential chain. When
//! AWS_KMS_KEY_ARN is unset the example prints a notice and exits without
//! touching the database or KMS.

use std::io::BufReader;

use aws_advanced_rust_driver_wrapper_core::encryption::{
    MetadataError, Row as MetadataQueryRow, SchemaQueryExecutor,
};
use aws_advanced_rust_driver_wrapper_core::{
    PluginError, SchemaName, install_column_trigger, install_enforcement_function,
};
use aws_sdk_kms::types::DataKeySpec;
use aws_tokio_postgres::{App, AwsGenericClient, connect};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use rand::RngCore;
use rustls::ClientConfig;
use rustls::RootCertStore;
use tokio_postgres_rustls::MakeRustlsConnect;

/// Default path to RDS CA bundle in the examples folder.
const DEFAULT_RDS_CA_BUNDLE: &str =
    concat!(env!("CARGO_MANIFEST_DIR"), "/examples/global-bundle.pem");

/// The metadata schema the plugin and the provisioning share.
const SCHEMA: &str = "public";
/// The demo application table.
const TABLE: &str = "enc_users";
/// The encrypted column on the demo table.
const COLUMN: &str = "ssn";
/// The plaintext written through the wrapper and expected back on read.
const SECRET: &str = "111-11-1111";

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
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("Failed to install default CryptoProvider");

    dotenvy::dotenv().ok();

    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Info)
        .init();

    let Ok(key_arn) = std::env::var("AWS_KMS_KEY_ARN") else {
        println!("AWS_KMS_KEY_ARN not set; the KMS example is a no-op without a key. Exiting.");
        return Ok(());
    };

    let host = std::env::var("DB_HOST").expect("DB_HOST must be set");
    let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".to_string());
    let user = std::env::var("DB_USER").expect("DB_USER must be set");
    let password = std::env::var("DB_PASSWORD").expect("DB_PASSWORD must be set");
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "postgres".to_string());
    let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".to_string());

    let tls = MakeRustlsConnect::new(rustls_config().map_err(PluginError::from)?);

    let base_conn = format!(
        "host={host} port={port} user={user} password={password} dbname={dbname} sslmode=require"
    );

    // 1. Provision over a plain connection (no plugin): metadata tables, the
    //    demo table, a data key generated through KMS, the metadata row, and the
    //    server-side enforcement trigger.
    println!("Provisioning encryption metadata over a plain connection...");
    provision(&base_conn, &tls, &key_arn, &region).await?;
    println!("Provisioning complete.");

    // 2. Open the wrapper client with the plugin enabled and round-trip a value.
    let wrapper_conn = format!(
        "{base_conn} wrapperPlugins=sqlParser,kmsEncryption \
         encryption_kms_region={region} encryption_metadata_schema={SCHEMA}"
    );

    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone()).await?;

    let mut tx = client.transaction().await?;
    tx.execute(
        &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
        &[&"Alice", &SECRET],
    )
    .await?;
    println!("Inserted a row through the wrapper; the plugin encrypted the column.");

    let row = tx
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&"Alice"],
        )
        .await?;
    let decrypted: String = row
        .try_get::<_, String>(COLUMN)
        .map_err(|e| PluginError::configuration(format!("read failed: {e}")))?;
    tx.commit().await?;

    println!("Read back through the wrapper: {decrypted:?}");
    assert_eq!(
        decrypted, SECRET,
        "the wrapper must decrypt the stored value"
    );

    // 3. Prove the stored bytes are ciphertext at rest over a plain connection.
    let (plain, join) = plain_connect(&base_conn, &tls).await?;
    let stored: Vec<u8> = plain
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&"Alice"],
        )
        .await
        .map_err(to_plugin_error)?
        .get(0);
    println!(
        "At-rest stored bytes: {} bytes (first 16: {:02x?})",
        stored.len(),
        &stored[..stored.len().min(16)]
    );
    assert!(
        stored.len() >= 65,
        "an encrypted payload is at least 65 bytes"
    );
    assert!(
        !contains(&stored, SECRET.as_bytes()),
        "the plaintext must not appear in the stored bytes"
    );
    println!("Confirmed: the plaintext does not appear in the stored bytes.");

    // 4. Best-effort cleanup, then close the plain connection.
    cleanup(&plain).await;
    drop(plain);
    let _ = join.await;

    println!("KMS encryption example completed.");
    Ok(())
}

/// Opens a plain `tokio_postgres` connection (no wrapper, no plugin) over the
/// same rustls TLS, returning the client and the driver task handle.
async fn plain_connect(
    conn_str: &str,
    tls: &MakeRustlsConnect,
) -> Result<(tokio_postgres::Client, tokio::task::JoinHandle<()>), PluginError> {
    let (client, connection) = tokio_postgres::connect(conn_str, tls.clone())
        .await
        .map_err(to_plugin_error)?;
    let join = tokio::spawn(async move {
        if let Err(e) = connection.await {
            log::debug!("plain connection ended: {e}");
        }
    });
    Ok((client, join))
}

/// Runs the one-time setup over a plain connection: creates the metadata tables
/// and demo table, generates a data key through KMS, stores the key row and the
/// column's metadata row, and installs the enforcement function and trigger.
async fn provision(
    conn_str: &str,
    tls: &MakeRustlsConnect,
    key_arn: &str,
    region: &str,
) -> Result<(), PluginError> {
    let (plain, join) = plain_connect(conn_str, tls).await?;

    create_metadata_tables(&plain).await?;
    create_demo_table(&plain).await?;

    let key_id = store_data_key(&plain, key_arn, region).await?;
    link_column(&plain, key_id).await?;
    install_trigger(&plain).await?;

    drop(plain);
    let _ = join.await;
    Ok(())
}

/// Creates the `key_storage` and `encryption_metadata` tables if absent. The
/// column sets match what the plugin reads at runtime.
async fn create_metadata_tables(plain: &tokio_postgres::Client) -> Result<(), PluginError> {
    plain
        .batch_execute(&format!(
            "CREATE TABLE IF NOT EXISTS {SCHEMA}.key_storage (\
                id SERIAL PRIMARY KEY, \
                key_id TEXT UNIQUE NOT NULL, \
                name TEXT NOT NULL, \
                master_key_arn TEXT NOT NULL, \
                encrypted_data_key TEXT NOT NULL, \
                hmac_key BYTEA NOT NULL, \
                key_spec TEXT NOT NULL, \
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(), \
                last_used_at TIMESTAMPTZ);
            CREATE TABLE IF NOT EXISTS {SCHEMA}.encryption_metadata (\
                table_name TEXT NOT NULL, \
                column_name TEXT NOT NULL, \
                encryption_algorithm TEXT NOT NULL, \
                key_id INTEGER NOT NULL REFERENCES {SCHEMA}.key_storage(id), \
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(), \
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), \
                PRIMARY KEY (table_name, column_name));"
        ))
        .await
        .map_err(to_plugin_error)
}

/// Creates the demo application table. An encrypted column is stored as BYTEA.
async fn create_demo_table(plain: &tokio_postgres::Client) -> Result<(), PluginError> {
    plain
        .batch_execute(&format!(
            "CREATE TABLE IF NOT EXISTS {SCHEMA}.{TABLE} \
             (id SERIAL PRIMARY KEY, name TEXT, {COLUMN} BYTEA)"
        ))
        .await
        .map_err(to_plugin_error)
}

/// Generates a data key through KMS, stores its wrapped form and a fresh HMAC
/// key in `key_storage`, and returns the new row's surrogate id. The plaintext
/// data key is dropped here; only its encrypted form reaches the database.
async fn store_data_key(
    plain: &tokio_postgres::Client,
    key_arn: &str,
    region: &str,
) -> Result<i32, PluginError> {
    let sdk_config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(region.to_string()))
        .load()
        .await;
    let kms = aws_sdk_kms::Client::new(&sdk_config);

    let data_key = kms
        .generate_data_key()
        .key_id(key_arn)
        .key_spec(DataKeySpec::Aes256)
        .send()
        .await
        .map_err(|e| PluginError::configuration(format!("generate_data_key failed: {e}")))?;

    let ciphertext = data_key
        .ciphertext_blob()
        .ok_or_else(|| PluginError::configuration("KMS returned no ciphertext blob".to_string()))?;
    let encrypted_data_key = BASE64.encode(ciphertext.as_ref());

    let mut hmac_key = vec![0u8; 32];
    rand::rng().fill_bytes(&mut hmac_key);

    let key_uuid = uuid_like();
    let row = plain
        .query_one(
            &format!(
                "INSERT INTO {SCHEMA}.key_storage \
                 (key_id, name, master_key_arn, encrypted_data_key, hmac_key, key_spec, last_used_at) \
                 VALUES ($1, $2, $3, $4, $5, 'AES_256', now()) RETURNING id"
            ),
            &[
                &key_uuid,
                &format!("key-{TABLE}-{COLUMN}"),
                &key_arn,
                &encrypted_data_key,
                &hmac_key,
            ],
        )
        .await
        .map_err(to_plugin_error)?;
    Ok(row.get::<_, i32>("id"))
}

/// Links the demo column to the stored key by inserting the `encryption_metadata`
/// row, idempotent on re-runs.
async fn link_column(plain: &tokio_postgres::Client, key_id: i32) -> Result<(), PluginError> {
    plain
        .execute(
            &format!(
                "INSERT INTO {SCHEMA}.encryption_metadata \
                 (table_name, column_name, encryption_algorithm, key_id) \
                 VALUES ($1, $2, 'AES-256-GCM', $3) ON CONFLICT DO NOTHING"
            ),
            &[&TABLE, &COLUMN, &key_id],
        )
        .await
        .map_err(to_plugin_error)?;
    Ok(())
}

/// Installs the server-side enforcement function and the column trigger through
/// the admin utility, which issues the statements over the plain connection via
/// the executor adapter below.
async fn install_trigger(plain: &tokio_postgres::Client) -> Result<(), PluginError> {
    let schema = SchemaName::new(SCHEMA)?;
    let mut exec = PlainExecutor { client: plain };
    install_enforcement_function(&mut exec, &schema).await?;
    install_column_trigger(&mut exec, &schema, TABLE, COLUMN).await?;
    Ok(())
}

/// A narrow executor over a plain `tokio_postgres::Client`, letting the admin
/// utility issue its setup statements without the full wrapper stack. Each
/// parameter the admin passes is a text value, bound as `TEXT`.
struct PlainExecutor<'a> {
    client: &'a tokio_postgres::Client,
}

impl SchemaQueryExecutor for PlainExecutor<'_> {
    async fn query_scalars(
        &mut self,
        sql: &str,
        params: &[&str],
    ) -> Result<Vec<MetadataQueryRow>, MetadataError> {
        let bound: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params
            .iter()
            .map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync))
            .collect();
        let rows = self
            .client
            .query(sql, &bound)
            .await
            .map_err(|e| MetadataError::Query(e.to_string()))?;
        Ok(rows.iter().map(row_to_metadata_row).collect())
    }

    async fn execute(&mut self, sql: &str) -> Result<(), MetadataError> {
        self.client
            .batch_execute(sql)
            .await
            .map_err(|e| MetadataError::Query(e.to_string()))
    }
}

/// Reads every column of a driver row as optional text, matching the admin
/// utility's scalar-query expectations.
fn row_to_metadata_row(row: &tokio_postgres::Row) -> MetadataQueryRow {
    let columns = (0..row.len())
        .map(|i| row.try_get::<_, Option<String>>(i).unwrap_or(None))
        .collect();
    MetadataQueryRow::new(columns)
}

/// Best-effort teardown of the demo table and its trigger.
async fn cleanup(plain: &tokio_postgres::Client) {
    let _ = plain
        .batch_execute(&format!("DROP TABLE IF EXISTS {SCHEMA}.{TABLE} CASCADE"))
        .await;
}

/// Whether `haystack` contains `needle` as a contiguous byte substring.
fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// A random UUID-like identifier for the `key_id` column. The example avoids a
/// uuid dependency; the value only needs to be unique.
fn uuid_like() -> String {
    let mut bytes = [0u8; 16];
    rand::rng().fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Maps a `tokio_postgres` error from the plain connection onto a `PluginError`.
fn to_plugin_error(e: tokio_postgres::Error) -> PluginError {
    PluginError::configuration(format!("plain connection error: {e}"))
}
