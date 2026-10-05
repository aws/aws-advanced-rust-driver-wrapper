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

//! Round-trip integration test for client-side column encryption with KMS.
//!
//! Provisions the metadata over a plain connection with raw SQL (no plugin and
//! no admin utility, so a utility bug cannot hide a path bug), writes a value
//! through the wrapper, and checks it comes back decrypted while the stored
//! bytes are ciphertext at rest. The trigger's rejection of a direct plaintext
//! write is checked over the plain connection.
//!
//! The test early-returns, counting as passed, when `AWS_KMS_KEY_ARN` or
//! `DB_HOST` is unset, so it is inert without a live database and KMS key. When
//! both are set it needs AWS credentials from the standard SDK credential chain.

use std::io::BufReader;

use aws_advanced_rust_driver_wrapper_core::encryption::{
    MetadataError, Row as MetadataQueryRow, SchemaQueryExecutor,
};
use aws_sdk_kms::types::DataKeySpec;
use aws_tokio_postgres::{App, AwsGenericClient, connect};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use rand::RngCore;
use rustls::{ClientConfig, RootCertStore};
use tokio_postgres_rustls::MakeRustlsConnect;

/// The metadata schema the plugin and the provisioning share.
const SCHEMA: &str = "public";
/// The table used by this test. A dedicated name keeps it clear of other data.
const TABLE: &str = "enc_users_it";
/// The encrypted column.
const COLUMN: &str = "ssn";

/// Builds a rustls client config trusting the webpki roots plus an optional RDS
/// CA bundle, so the test connects to an RDS endpoint requiring TLS.
fn rustls_config() -> ClientConfig {
    let mut root_store = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let bundle_path = std::env::var("RDS_CA_BUNDLE").unwrap_or_else(|_| {
        concat!(env!("CARGO_MANIFEST_DIR"), "/examples/global-bundle.pem").to_string()
    });
    if std::path::Path::new(&bundle_path).exists()
        && let Ok(pem) = std::fs::read(&bundle_path)
    {
        let mut reader = BufReader::new(pem.as_slice());
        for cert in rustls_pemfile::certs(&mut reader).flatten() {
            let _ = root_store.add(cert);
        }
    }
    ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth()
}

/// The base libpq connection string (no wrapper properties) from the DB env vars.
fn base_conn_str() -> String {
    let host = std::env::var("DB_HOST").expect("DB_HOST checked by the caller");
    let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".to_string());
    let user = std::env::var("DB_USER").expect("DB_USER must be set");
    let password = std::env::var("DB_PASSWORD").expect("DB_PASSWORD must be set");
    let dbname = std::env::var("DB_NAME").unwrap_or_else(|_| "postgres".to_string());
    format!(
        "host={host} port={port} user={user} password={password} dbname={dbname} sslmode=require"
    )
}

/// Opens a plain `tokio_postgres` connection (no wrapper, no plugin), returning
/// the client and the driver task handle.
async fn plain_connect(
    conn_str: &str,
    tls: &MakeRustlsConnect,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    let (client, connection) = tokio_postgres::connect(conn_str, tls.clone())
        .await
        .expect("plain connect failed");
    let join = tokio::spawn(async move {
        let _ = connection.await;
    });
    (client, join)
}

/// Generates a data key through KMS, stores its wrapped form and a fresh HMAC
/// key, writes the metadata row, and installs the enforcement trigger — all over
/// the plain connection with raw SQL. Returns nothing; the demo column is ready
/// for encrypted writes afterwards.
async fn provision(plain: &tokio_postgres::Client, key_arn: &str, region: &str) {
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
                PRIMARY KEY (table_name, column_name));
            CREATE TABLE IF NOT EXISTS {SCHEMA}.{TABLE} \
                (id SERIAL PRIMARY KEY, name TEXT, {COLUMN} BYTEA);"
        ))
        .await
        .expect("create tables failed");

    let key_id = store_data_key(plain, key_arn, region).await;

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
        .expect("insert metadata row failed");

    install_trigger(plain).await;
}

/// Generates a data key through KMS and stores it, returning its surrogate id.
async fn store_data_key(plain: &tokio_postgres::Client, key_arn: &str, region: &str) -> i32 {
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
        .expect("generate_data_key failed");

    let ciphertext = data_key.ciphertext_blob().expect("no ciphertext blob");
    let encrypted_data_key = BASE64.encode(ciphertext.as_ref());

    let mut hmac_key = vec![0u8; 32];
    rand::rng().fill_bytes(&mut hmac_key);

    let row = plain
        .query_one(
            &format!(
                "INSERT INTO {SCHEMA}.key_storage \
                 (key_id, name, master_key_arn, encrypted_data_key, hmac_key, key_spec, last_used_at) \
                 VALUES ($1, $2, $3, $4, $5, 'AES_256', now()) RETURNING id"
            ),
            &[
                &random_hex(),
                &format!("key-{TABLE}-{COLUMN}"),
                &key_arn,
                &encrypted_data_key,
                &hmac_key,
            ],
        )
        .await
        .expect("insert key_storage row failed");
    row.get::<_, i32>("id")
}

/// Installs the enforcement function and the per-column trigger over the plain
/// connection through the admin utility.
async fn install_trigger(plain: &tokio_postgres::Client) {
    use aws_advanced_rust_driver_wrapper_core::{
        SchemaName, install_column_trigger, install_enforcement_function,
    };
    let schema = SchemaName::new(SCHEMA).expect("valid schema");
    let mut exec = PlainExecutor { client: plain };
    install_enforcement_function(&mut exec, &schema)
        .await
        .expect("install enforcement function failed");
    install_column_trigger(&mut exec, &schema, TABLE, COLUMN)
        .await
        .expect("install column trigger failed");
}

/// A narrow executor over a plain `tokio_postgres::Client`, used by the admin
/// utility to issue its setup statements without the full wrapper stack.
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
        Ok(rows
            .iter()
            .map(|row| {
                let columns = (0..row.len())
                    .map(|i| row.try_get::<_, Option<String>>(i).unwrap_or(None))
                    .collect();
                MetadataQueryRow::new(columns)
            })
            .collect())
    }

    async fn execute(&mut self, sql: &str) -> Result<(), MetadataError> {
        self.client
            .batch_execute(sql)
            .await
            .map_err(|e| MetadataError::Query(e.to_string()))
    }
}

/// Best-effort teardown of the test table and its trigger.
async fn teardown(plain: &tokio_postgres::Client) {
    let _ = plain
        .batch_execute(&format!("DROP TABLE IF EXISTS {SCHEMA}.{TABLE} CASCADE"))
        .await;
}

/// Whether `haystack` contains `needle` as a contiguous byte substring.
fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// A random hex string for the unique `key_id` column.
fn random_hex() -> String {
    let mut bytes = [0u8; 16];
    rand::rng().fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Installs the rustls crypto provider once per process. The default provider
/// can only be installed once, so tests that each need TLS share this guard
/// rather than racing to install it.
fn install_crypto_provider() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

#[tokio::test]
async fn kms_round_trip() {
    let Ok(key_arn) = std::env::var("AWS_KMS_KEY_ARN") else {
        println!("AWS_KMS_KEY_ARN not set; skipping KMS integration test");
        return;
    };
    if std::env::var("DB_HOST").is_err() {
        println!("DB_HOST not set; skipping KMS integration test");
        return;
    }

    install_crypto_provider();

    let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".to_string());
    let tls = MakeRustlsConnect::new(rustls_config());
    let base_conn = base_conn_str();

    // Provision over a plain connection, then keep it for the at-rest checks.
    let (plain, plain_join) = plain_connect(&base_conn, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    // Round-trip a value and a NULL through the wrapper client.
    let wrapper_conn = format!(
        "{base_conn} wrapperPlugins=sqlParser,kmsEncryption \
         encryptionKmsRegion={region} encryptionMetadataSchema={SCHEMA}"
    );
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    let secret = "111-11-1111";
    {
        let mut tx = client.transaction().await.expect("begin failed");
        tx.execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
            &[&"Alice", &secret],
        )
        .await
        .expect("encrypted insert failed");
        tx.execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
            &[&"Bob", &Option::<Vec<u8>>::None],
        )
        .await
        .expect("null insert failed");
        tx.commit().await.expect("commit failed");
    }

    // A String column round-trips through the wrapper.
    let row = client
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&"Alice"],
        )
        .await
        .expect("read failed");
    let decrypted: String = row.try_get::<_, String>(COLUMN).expect("decrypt failed");
    assert_eq!(
        decrypted, secret,
        "the wrapper must decrypt the stored value"
    );

    // A NULL stays NULL through the wrapper.
    let null_row = client
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&"Bob"],
        )
        .await
        .expect("read null failed");
    // A NULL in an encrypted column skips decryption and delegates to the raw
    // bytea column, so it reads back as a bytea-typed None rather than a
    // decrypted String.
    let null_value: Option<Vec<u8>> = null_row
        .try_get::<_, Option<Vec<u8>>>(COLUMN)
        .expect("read null column failed");
    assert_eq!(null_value, None, "a NULL column reads back as None");

    // The stored bytes are ciphertext at rest over the plain connection.
    let stored: Vec<u8> = plain
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&"Alice"],
        )
        .await
        .expect("plain read failed")
        .get(0);
    assert!(
        stored.len() >= 65,
        "an encrypted payload is at least 65 bytes, got {}",
        stored.len()
    );
    assert!(
        !contains(&stored, secret.as_bytes()),
        "the plaintext must not appear in the stored bytes"
    );

    // The trigger rejects a direct plaintext write over the plain connection.
    let plaintext_write = plain
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
            &[&"Mallory", &b"not-a-valid-payload".to_vec()],
        )
        .await;
    assert!(
        plaintext_write.is_err(),
        "the enforcement trigger must reject a plaintext write to the column"
    );

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// Whether the live DB and KMS key are configured. The type and cache tests
/// early-return the same way `kms_round_trip` does when they are not.
fn live_env() -> Option<(String, String)> {
    let key_arn = std::env::var("AWS_KMS_KEY_ARN").ok()?;
    std::env::var("DB_HOST").ok()?;
    let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".to_string());
    Some((key_arn, region))
}

/// Every supported type round-trips through one encrypted column: a value bound
/// as that type is encrypted on write and decoded back to the same type on read,
/// because the type marker travels inside the stored payload. The column is
/// `BYTEA` regardless of the logical type, so the single demo column serves them
/// all.
#[tokio::test]
async fn kms_all_types_round_trip() {
    let Some((key_arn, region)) = live_env() else {
        println!("AWS_KMS_KEY_ARN/DB_HOST not set; skipping KMS integration test");
        return;
    };

    install_crypto_provider();

    let tls = MakeRustlsConnect::new(rustls_config());
    let base_conn = base_conn_str();
    let (plain, plain_join) = plain_connect(&base_conn, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = format!(
        "{base_conn} wrapperPlugins=sqlParser,kmsEncryption \
         encryption_kms_region={region} encryption_metadata_schema={SCHEMA}"
    );
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    // Each case writes one typed value under a distinct name, then reads it back
    // as the same Rust type and asserts equality, plus ciphertext at rest.
    let text = "123-45-6789".to_string();
    let bytes = vec![0x00u8, 0x01, 0xfe, 0xff, 0x10];
    insert_typed(&mut client, "t_text", &text).await;
    insert_typed(&mut client, "t_int4", &-42i32).await;
    insert_typed(&mut client, "t_int8", &9_000_000_000i64).await;
    insert_typed(&mut client, "t_bool", &true).await;
    insert_typed(&mut client, "t_f64", &2.5f64).await;
    insert_typed(&mut client, "t_f32", &1.25f32).await;
    insert_typed(&mut client, "t_bytea", &bytes).await;

    assert_eq!(read_typed::<String>(&mut client, "t_text").await, text);
    assert_eq!(read_typed::<i32>(&mut client, "t_int4").await, -42);
    assert_eq!(
        read_typed::<i64>(&mut client, "t_int8").await,
        9_000_000_000
    );
    assert!(read_typed::<bool>(&mut client, "t_bool").await);
    assert_eq!(read_typed::<f64>(&mut client, "t_f64").await, 2.5);
    assert_eq!(read_typed::<f32>(&mut client, "t_f32").await, 1.25);
    assert_eq!(read_typed::<Vec<u8>>(&mut client, "t_bytea").await, bytes);

    // None of the stored values hold their plaintext at rest.
    for (name, needle) in [
        ("t_text", text.as_bytes().to_vec()),
        ("t_bytea", bytes.clone()),
    ] {
        let stored: Vec<u8> = plain
            .query_one(
                &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
                &[&name],
            )
            .await
            .expect("plain read failed")
            .get(0);
        assert!(
            stored.len() >= 65 && !contains(&stored, &needle),
            "{name} must be stored as ciphertext"
        );
    }

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// Reading the same encrypted value repeatedly keeps decrypting correctly, so
/// the data-key cache serves later reads rather than breaking them. (That the
/// cache avoids a second KMS call is asserted deterministically by the key
/// manager unit tests; here the point is that repeated live reads stay correct.)
#[tokio::test]
async fn kms_repeated_reads_use_the_cache() {
    let Some((key_arn, region)) = live_env() else {
        println!("AWS_KMS_KEY_ARN/DB_HOST not set; skipping KMS integration test");
        return;
    };

    install_crypto_provider();

    let tls = MakeRustlsConnect::new(rustls_config());
    let base_conn = base_conn_str();
    let (plain, plain_join) = plain_connect(&base_conn, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = format!(
        "{base_conn} wrapperPlugins=sqlParser,kmsEncryption \
         encryption_kms_region={region} encryption_metadata_schema={SCHEMA}"
    );
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    let secret = "repeat-me".to_string();
    insert_typed(&mut client, "cache", &secret).await;

    // Several reads on the same connection: the first warms the data-key cache,
    // the rest are served from it. All must decrypt to the same value.
    for _ in 0..5 {
        assert_eq!(read_typed::<String>(&mut client, "cache").await, secret);
    }

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// The read path resolves an encrypted column from the result's own metadata
/// (its base table and column), so decryption follows the value through query
/// shapes that keep that metadata: an alias, `SELECT *`, a self-join, and a
/// subquery that selects the column straight through. Shapes that detach the
/// value from its base column — a view, a computed expression, and the
/// simple-query protocol — carry no base-column id in the result metadata, so
/// they are not decrypted and return the stored ciphertext rather than the
/// plaintext.
#[tokio::test]
async fn kms_read_shapes() {
    let Some((key_arn, region)) = live_env() else {
        println!("AWS_KMS_KEY_ARN/DB_HOST not set; skipping KMS integration test");
        return;
    };

    install_crypto_provider();

    let tls = MakeRustlsConnect::new(rustls_config());
    let base_conn = base_conn_str();
    let (plain, plain_join) = plain_connect(&base_conn, &tls).await;
    teardown(&plain).await;
    let _ = plain
        .batch_execute(&format!("DROP VIEW IF EXISTS {SCHEMA}.enc_users_it_v"))
        .await;
    provision(&plain, &key_arn, &region).await;
    // A plain view over the encrypted column, for the view read-shape.
    plain
        .batch_execute(&format!(
            "CREATE VIEW {SCHEMA}.enc_users_it_v AS SELECT name, {COLUMN} FROM {SCHEMA}.{TABLE}"
        ))
        .await
        .expect("create view failed");

    let wrapper_conn = format!(
        "{base_conn} wrapperPlugins=sqlParser,kmsEncryption \
         encryption_kms_region={region} encryption_metadata_schema={SCHEMA}"
    );
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    let secret = "123-45-6789".to_string();
    insert_typed(&mut client, "Alice", &secret).await;

    // Shapes that keep the base-column metadata: each decrypts to the plaintext.
    // The decrypted value is read from the column by name where the shape keeps
    // the name, and by position where it is aliased.
    let aliased: String = client
        .query_one(
            &format!("SELECT {COLUMN} AS secret FROM {TABLE} WHERE name = $1"),
            &[&"Alice"],
        )
        .await
        .expect("aliased read failed")
        .try_get::<_, String>("secret")
        .expect("aliased decrypt failed");
    assert_eq!(aliased, secret, "an aliased column still decrypts");

    let star_row = client
        .query_one(
            &format!("SELECT * FROM {TABLE} WHERE name = $1"),
            &[&"Alice"],
        )
        .await
        .expect("select * read failed");
    assert_eq!(
        star_row.try_get::<_, String>(COLUMN).expect("star decrypt"),
        secret,
        "SELECT * still decrypts the encrypted column"
    );

    let joined: String = client
        .query_one(
            &format!(
                "SELECT a.{COLUMN} FROM {TABLE} a JOIN {TABLE} b ON a.id = b.id WHERE a.name = $1"
            ),
            &[&"Alice"],
        )
        .await
        .expect("joined read failed")
        .try_get::<_, String>(COLUMN)
        .expect("joined decrypt failed");
    assert_eq!(joined, secret, "a self-join still decrypts");

    // A view's output column reports no base table/column id in the result
    // metadata, so the plugin cannot recognize it as encrypted and returns the
    // stored ciphertext rather than the plaintext. Reading it as a String (the
    // decrypted type) would fail the type check, so it is read as raw bytea.
    let via_view: Vec<u8> = client
        .query_one(
            &format!("SELECT {COLUMN} FROM {SCHEMA}.enc_users_it_v WHERE name = $1"),
            &[&"Alice"],
        )
        .await
        .expect("view read failed")
        .try_get::<_, Vec<u8>>(COLUMN)
        .expect("view bytea read failed");
    assert!(
        via_view.len() >= 65 && !contains(&via_view, secret.as_bytes()),
        "a view column is not decrypted and returns ciphertext"
    );

    let via_subquery: String = client
        .query_one(
            &format!("SELECT {COLUMN} FROM (SELECT {COLUMN} FROM {TABLE} WHERE name = $1) q"),
            &[&"Alice"],
        )
        .await
        .expect("subquery read failed")
        .try_get::<_, String>(COLUMN)
        .expect("subquery decrypt failed");
    assert_eq!(
        via_subquery, secret,
        "a pass-through subquery still decrypts"
    );

    // A computed expression detaches the value from its base column, so the
    // result metadata carries no table/column id and the plugin does not
    // decrypt it. The server computed `length()` over the ciphertext, so the
    // number is whatever the ciphertext length is — never the plaintext.
    let computed_len: i32 = client
        .query_one(
            &format!("SELECT length({COLUMN}) AS n FROM {TABLE} WHERE name = $1"),
            &[&"Alice"],
        )
        .await
        .expect("computed read failed")
        .try_get::<_, i32>("n")
        .expect("computed read decode failed");
    assert!(
        computed_len >= 65,
        "length() runs over the stored ciphertext, which is at least 65 bytes, got {computed_len}"
    );

    // The simple-query protocol returns stored bytes undecrypted (a documented
    // limitation). Read over the plain connection's simple path and confirm the
    // plaintext does not appear.
    let simple = plain
        .simple_query(&format!(
            "SELECT encode({COLUMN}, 'escape') FROM {TABLE} WHERE name = 'Alice'"
        ))
        .await
        .expect("simple_query failed");
    let simple_text = simple.iter().find_map(|m| match m {
        tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
        _ => None,
    });
    if let Some(text) = simple_text {
        assert!(
            !text.contains(&secret),
            "simple_query must not surface the plaintext"
        );
    }

    let _ = plain
        .batch_execute(&format!("DROP VIEW IF EXISTS {SCHEMA}.enc_users_it_v"))
        .await;
    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// The write path maps `$N` placeholders to their columns across the write
/// shapes the analyzer understands, so each shape encrypts the bound value: a
/// multi-row INSERT, an upsert's DO UPDATE assignment, an UPDATE, a MERGE, and a
/// data-modifying CTE. Each is verified by reading the value back decrypted and
/// confirming the stored bytes are ciphertext. Shapes the analyzer cannot map
/// safely are refused before the database call: a non-parameter value written
/// to the encrypted column, and a multi-statement `batch_execute` touching it.
#[tokio::test]
async fn kms_write_shapes() {
    let Some((key_arn, region)) = live_env() else {
        println!("AWS_KMS_KEY_ARN/DB_HOST not set; skipping KMS integration test");
        return;
    };

    install_crypto_provider();

    let tls = MakeRustlsConnect::new(rustls_config());
    let base_conn = base_conn_str();
    let (plain, plain_join) = plain_connect(&base_conn, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;
    // The upsert case targets `name`, so it needs a unique constraint to conflict on.
    plain
        .batch_execute(&format!(
            "ALTER TABLE {SCHEMA}.{TABLE} ADD CONSTRAINT enc_users_it_name_uq UNIQUE (name)"
        ))
        .await
        .expect("add unique(name) failed");

    let wrapper_conn = format!(
        "{base_conn} wrapperPlugins=sqlParser,kmsEncryption \
         encryption_kms_region={region} encryption_metadata_schema={SCHEMA}"
    );
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    // Reads an encrypted value back decrypted and asserts it, then asserts the
    // stored bytes over the plain connection are ciphertext.
    async fn assert_encrypted(
        client: &mut impl AwsGenericClient,
        plain: &tokio_postgres::Client,
        name: &str,
        expected: &str,
    ) {
        let got: String = client
            .query_one(
                &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
                &[&name],
            )
            .await
            .unwrap_or_else(|e| panic!("read {name} failed: {e}"))
            .try_get::<_, String>(COLUMN)
            .unwrap_or_else(|e| panic!("decrypt {name} failed: {e}"));
        assert_eq!(got, expected, "{name} must decrypt to the written value");

        let stored: Vec<u8> = plain
            .query_one(
                &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
                &[&name],
            )
            .await
            .unwrap_or_else(|e| panic!("plain read {name} failed: {e}"))
            .get(0);
        assert!(
            stored.len() >= 65 && !contains(&stored, expected.as_bytes()),
            "{name} must be stored as ciphertext"
        );
    }

    // Multi-row INSERT: every row's bound value is encrypted.
    client
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2), ($3, $4)"),
            &[&"mr1", &"aaa-11", &"mr2", &"bbb-22"],
        )
        .await
        .expect("multi-row insert failed");
    assert_encrypted(&mut client, &plain, "mr1", "aaa-11").await;
    assert_encrypted(&mut client, &plain, "mr2", "bbb-22").await;

    // Upsert: the DO UPDATE assignment binds a new encrypted value.
    client
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
            &[&"ups", &"first"],
        )
        .await
        .expect("upsert seed failed");
    client
        .execute(
            &format!(
                "INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2) \
                 ON CONFLICT (name) DO UPDATE SET {COLUMN} = $3"
            ),
            &[&"ups", &"ignored", &"second"],
        )
        .await
        .expect("upsert update failed");
    assert_encrypted(&mut client, &plain, "ups", "second").await;

    // UPDATE: the SET assignment is encrypted.
    client
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
            &[&"upd", &"before"],
        )
        .await
        .expect("update seed failed");
    client
        .execute(
            &format!("UPDATE {TABLE} SET {COLUMN} = $1 WHERE name = $2"),
            &[&"after", &"upd"],
        )
        .await
        .expect("update failed");
    assert_encrypted(&mut client, &plain, "upd", "after").await;

    // MERGE: the matched/not-matched clauses encrypt their bound values.
    client
        .execute(
            &format!(
                "MERGE INTO {TABLE} t USING (SELECT $1::text AS name, $2::text AS secret) s \
                 ON t.name = s.name \
                 WHEN NOT MATCHED THEN INSERT (name, {COLUMN}) VALUES (s.name, $3)"
            ),
            &[&"mrg", &"mrg", &"merged"],
        )
        .await
        .expect("merge failed");
    assert_encrypted(&mut client, &plain, "mrg", "merged").await;

    // Data-modifying CTE: the INSERT inside the WITH clause is encrypted.
    client
        .execute(
            &format!(
                "WITH w AS (INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2) RETURNING id) \
                 SELECT id FROM w"
            ),
            &[&"cte", &"cte-secret"],
        )
        .await
        .expect("cte insert failed");
    assert_encrypted(&mut client, &plain, "cte", "cte-secret").await;

    // Refusal: a non-parameter value written to the encrypted column is refused
    // before any database call, because it cannot be encrypted.
    let non_param = client
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, 'literal-secret')"),
            &[&"lit"],
        )
        .await;
    assert!(
        non_param.is_err(),
        "a literal written to an encrypted column must be refused"
    );

    // Refusal: a multi-statement batch that writes the encrypted column is
    // refused; batch statements carry no parameters, so the value could only be
    // a literal.
    let batch = client
        .batch_execute(&format!(
            "INSERT INTO {TABLE} (name, {COLUMN}) VALUES ('b1', 'x'); \
             INSERT INTO {TABLE} (name, {COLUMN}) VALUES ('b2', 'y')"
        ))
        .await;
    assert!(
        batch.is_err(),
        "a multi-statement batch writing an encrypted column must be refused"
    );

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// Rotating a column's data key leaves values written before the rotation
/// readable, because each stored value records the id of the key it was written
/// with and the read path resolves that key. After rotation a new write embeds
/// the new key's id. Rotation is done over the plain connection with raw SQL
/// (generate a second data key, store it, repoint `encryption_metadata.key_id`),
/// so the key_storage row for the old key is retained.
#[tokio::test]
async fn kms_key_rotation() {
    let Some((key_arn, region)) = live_env() else {
        println!("AWS_KMS_KEY_ARN/DB_HOST not set; skipping KMS integration test");
        return;
    };

    install_crypto_provider();

    let tls = MakeRustlsConnect::new(rustls_config());
    let base_conn = base_conn_str();
    let (plain, plain_join) = plain_connect(&base_conn, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    // The key id the column is configured with before rotation.
    let k1: i32 = plain
        .query_one(
            &format!(
                "SELECT key_id FROM {SCHEMA}.encryption_metadata \
                 WHERE table_name = $1 AND column_name = $2"
            ),
            &[&TABLE, &COLUMN],
        )
        .await
        .expect("read k1 failed")
        .get(0);

    let wrapper_conn = format!(
        "{base_conn} wrapperPlugins=sqlParser,kmsEncryption \
         encryption_kms_region={region} encryption_metadata_schema={SCHEMA}"
    );
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    // Write a value under k1 and confirm its stored payload names k1.
    let old_secret = "written-under-k1";
    insert_typed(&mut client, "pre", &old_secret).await;
    assert_eq!(
        stored_key_id(&plain, "pre").await,
        k1 as u32,
        "a value written before rotation names k1"
    );

    // Rotate: store a second data key and repoint the column to it.
    let k2 = store_data_key(&plain, &key_arn, &region).await;
    assert_ne!(k2, k1, "rotation uses a new key_storage id");
    plain
        .execute(
            &format!(
                "UPDATE {SCHEMA}.encryption_metadata SET key_id = $1, updated_at = now() \
                 WHERE table_name = $2 AND column_name = $3"
            ),
            &[&k2, &TABLE, &COLUMN],
        )
        .await
        .expect("repoint key_id failed");
    // The old key_storage row is retained, so the pre-rotation value stays
    // decryptable.
    let old_rows: i64 = plain
        .query_one(
            &format!("SELECT count(*) FROM {SCHEMA}.key_storage WHERE id = $1"),
            &[&k1],
        )
        .await
        .expect("count old key failed")
        .get(0);
    assert_eq!(old_rows, 1, "the old key is retained after rotation");

    // A fresh connection picks up the rotated configuration (the metadata is
    // loaded at connect/first use).
    let mut client2 = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("second wrapper connect failed");

    // The pre-rotation value still decrypts, resolved by its embedded k1 id.
    let read_old: String = client2
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&"pre"],
        )
        .await
        .expect("read pre failed")
        .try_get::<_, String>(COLUMN)
        .expect("decrypt pre failed");
    assert_eq!(
        read_old, old_secret,
        "a pre-rotation value stays readable after rotation"
    );

    // A new write embeds k2's id and reads back decrypted.
    let new_secret = "written-under-k2";
    insert_typed(&mut client2, "post", &new_secret).await;
    assert_eq!(
        stored_key_id(&plain, "post").await,
        k2 as u32,
        "a value written after rotation names k2"
    );
    let read_new: String = client2
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&"post"],
        )
        .await
        .expect("read post failed")
        .try_get::<_, String>(COLUMN)
        .expect("decrypt post failed");
    assert_eq!(read_new, new_secret, "a post-rotation value decrypts");

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// A column that held plaintext before encryption was enabled reads back as an
/// integrity failure by default, because a plaintext value carries no valid
/// HMAC tag. With `return_unverified_data` enabled the read instead returns the
/// stored bytes undecrypted, which lets an application migrate a column that
/// still holds some legacy plaintext. The enforcement trigger is deliberately
/// not installed here, since it would reject the legacy plaintext on write; the
/// scenario is a column whose plaintext predates both the trigger and the
/// plugin.
#[tokio::test]
async fn kms_legacy_plaintext() {
    let Some((key_arn, region)) = live_env() else {
        println!("AWS_KMS_KEY_ARN/DB_HOST not set; skipping KMS integration test");
        return;
    };

    install_crypto_provider();

    let tls = MakeRustlsConnect::new(rustls_config());
    let base_conn = base_conn_str();
    let (plain, plain_join) = plain_connect(&base_conn, &tls).await;
    teardown(&plain).await;

    // Provision the schema, table, key and metadata WITHOUT the enforcement
    // trigger, so a legacy plaintext value can be inserted directly.
    plain
        .batch_execute(&format!(
            "CREATE TABLE IF NOT EXISTS {SCHEMA}.key_storage (\
                id SERIAL PRIMARY KEY, key_id TEXT UNIQUE NOT NULL, name TEXT NOT NULL, \
                master_key_arn TEXT NOT NULL, encrypted_data_key TEXT NOT NULL, \
                hmac_key BYTEA NOT NULL, key_spec TEXT NOT NULL, \
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(), last_used_at TIMESTAMPTZ);
            CREATE TABLE IF NOT EXISTS {SCHEMA}.encryption_metadata (\
                table_name TEXT NOT NULL, column_name TEXT NOT NULL, \
                encryption_algorithm TEXT NOT NULL, \
                key_id INTEGER NOT NULL REFERENCES {SCHEMA}.key_storage(id), \
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(), \
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), \
                PRIMARY KEY (table_name, column_name));
            CREATE TABLE IF NOT EXISTS {SCHEMA}.{TABLE} \
                (id SERIAL PRIMARY KEY, name TEXT, {COLUMN} BYTEA);"
        ))
        .await
        .expect("create tables failed");
    let key_id = store_data_key(&plain, &key_arn, &region).await;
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
        .expect("insert metadata failed");

    // A legacy plaintext value stored directly in the encrypted column.
    let legacy = b"legacy-plaintext".to_vec();
    plain
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
            &[&"legacy", &legacy],
        )
        .await
        .expect("insert legacy plaintext failed");

    let wrapper_conn = format!(
        "{base_conn} wrapperPlugins=sqlParser,kmsEncryption \
         encryption_kms_region={region} encryption_metadata_schema={SCHEMA}"
    );
    let app = App::new();

    // Default mode: reading the legacy plaintext fails its integrity check.
    {
        let mut client = connect(&app, &wrapper_conn, tls.clone())
            .await
            .expect("default-mode connect failed");
        let err = client
            .query_one(
                &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
                &[&"legacy"],
            )
            .await
            .expect("read failed")
            .try_get::<_, Vec<u8>>(COLUMN)
            .expect_err("legacy plaintext must not read back cleanly in default mode");
        assert!(
            matches!(
                err,
                aws_tokio_postgres::AwsRowError::Encryption(
                    aws_advanced_rust_driver_wrapper_core::EncryptionError::HmacVerificationFailed
                )
            ),
            "default mode surfaces an integrity failure, got {err:?}"
        );
    }

    // Unverified mode: the same read returns the stored bytes undecrypted.
    {
        let unverified_conn = format!("{wrapper_conn} encryption_return_unverified_data=true");
        let mut client = connect(&app, &unverified_conn, tls.clone())
            .await
            .expect("unverified-mode connect failed");
        let got: Vec<u8> = client
            .query_one(
                &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
                &[&"legacy"],
            )
            .await
            .expect("read failed")
            .try_get::<_, Vec<u8>>(COLUMN)
            .expect("unverified mode returns the stored bytes");
        assert_eq!(
            got, legacy,
            "unverified mode returns the legacy plaintext bytes unchanged"
        );
    }

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// The enforcement trigger verifies the HMAC by the key id each stored value
/// names, so after a column is rotated from k1 to k2 the trigger still accepts
/// an unrelated change to a row that holds a pre-rotation (k1) payload: an
/// `UPDATE` of a different column carries the whole row — including the
/// unchanged k1 ciphertext — through the `BEFORE UPDATE` trigger, and that
/// ciphertext must verify under k1's key, not the current k2 key. The trigger
/// also rejects a plaintext written directly, without the plugin. Several
/// distinct pre-rotation values are checked so the tolerance does not depend on
/// a particular value.
#[tokio::test]
async fn kms_trigger_rotation_tolerance() {
    let Some((key_arn, region)) = live_env() else {
        println!("AWS_KMS_KEY_ARN/DB_HOST not set; skipping KMS integration test");
        return;
    };

    install_crypto_provider();

    let tls = MakeRustlsConnect::new(rustls_config());
    let base_conn = base_conn_str();
    let (plain, plain_join) = plain_connect(&base_conn, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;
    // A non-encrypted column to update independently of the encrypted one.
    plain
        .batch_execute(&format!(
            "ALTER TABLE {SCHEMA}.{TABLE} ADD COLUMN note TEXT"
        ))
        .await
        .expect("add note column failed");

    let wrapper_conn = format!(
        "{base_conn} wrapperPlugins=sqlParser,kmsEncryption \
         encryption_kms_region={region} encryption_metadata_schema={SCHEMA}"
    );
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    // Several rows written under k1.
    let values = ["val-one", "val-two", "val-three"];
    for (i, v) in values.iter().enumerate() {
        insert_typed(&mut client, &format!("row{i}"), v).await;
    }

    // A plaintext write to the encrypted column, bypassing the plugin, is
    // rejected by the trigger.
    let plaintext = plain
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
            &[&"evil", &b"obvious-plaintext".to_vec()],
        )
        .await;
    assert!(
        plaintext.is_err(),
        "the trigger must reject a plaintext written without the plugin"
    );

    // Rotate the column to a second key; the k1 key_storage row is retained.
    let k2 = store_data_key(&plain, &key_arn, &region).await;
    plain
        .execute(
            &format!(
                "UPDATE {SCHEMA}.encryption_metadata SET key_id = $1, updated_at = now() \
                 WHERE table_name = $2 AND column_name = $3"
            ),
            &[&k2, &TABLE, &COLUMN],
        )
        .await
        .expect("repoint key_id failed");

    // Updating the unrelated `note` column on each k1-payload row must be
    // accepted by the trigger even though the current key is now k2: the row's
    // encrypted column still holds a k1 payload, which the trigger verifies
    // under k1's key.
    for i in 0..values.len() {
        plain
            .execute(
                &format!("UPDATE {TABLE} SET note = $1 WHERE name = $2"),
                &[&"touched", &format!("row{i}")],
            )
            .await
            .unwrap_or_else(|e| {
                panic!("trigger rejected an unrelated update to a k1-payload row: {e}")
            });
    }

    // The pre-rotation values still read back decrypted after the unrelated
    // updates, through a fresh connection that sees the rotated configuration.
    let mut client2 = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("second wrapper connect failed");
    for (i, v) in values.iter().enumerate() {
        let got: String = client2
            .query_one(
                &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
                &[&format!("row{i}")],
            )
            .await
            .expect("read failed")
            .try_get::<_, String>(COLUMN)
            .expect("decrypt failed");
        assert_eq!(&got, v, "row{i} still decrypts after rotation and update");
    }

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// The encrypted column decrypts wherever it sits in the select list. Reading it
/// from a fixed position cannot catch an off-by-one in column identification, so
/// this reorders the select list — encrypted column first, then second, then
/// second with a trailing column — and reads each by name alongside a plain
/// neighbour. A one-place shift in column resolution would decrypt the neighbour
/// or hand back the stored bytes, both of which these assertions reject.
#[tokio::test]
async fn kms_decrypts_at_any_ordinal() {
    let Some((key_arn, region)) = live_env() else {
        println!("AWS_KMS_KEY_ARN/DB_HOST not set; skipping KMS integration test");
        return;
    };

    install_crypto_provider();

    let tls = MakeRustlsConnect::new(rustls_config());
    let base_conn = base_conn_str();
    let (plain, plain_join) = plain_connect(&base_conn, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = format!(
        "{base_conn} wrapperPlugins=sqlParser,kmsEncryption \
         encryption_kms_region={region} encryption_metadata_schema={SCHEMA}"
    );
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    let secret = "123-45-6789";
    let neighbour = "a plain neighbour";
    client
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
            &[&neighbour, &secret],
        )
        .await
        .expect("seed insert failed");

    // The encrypted column at ordinal 0, then 1, then 1 with a trailing column,
    // so a one-place shift cannot pass by luck. The plain neighbour is `name`.
    let shapes = [
        format!("SELECT {COLUMN}, name FROM {TABLE} WHERE name = $1"),
        format!("SELECT name, {COLUMN} FROM {TABLE} WHERE name = $1"),
        format!("SELECT name, {COLUMN}, id FROM {TABLE} WHERE name = $1"),
    ];
    for sql in &shapes {
        let row = client
            .query_one(sql, &[&neighbour])
            .await
            .unwrap_or_else(|e| panic!("read `{sql}` failed: {e}"));
        assert_eq!(
            row.try_get::<_, String>(COLUMN)
                .unwrap_or_else(|e| panic!("decrypt in `{sql}` failed: {e}")),
            secret,
            "the encrypted column decrypts regardless of its ordinal in `{sql}`"
        );
        assert_eq!(
            row.try_get::<_, String>("name")
                .unwrap_or_else(|e| panic!("read neighbour in `{sql}` failed: {e}")),
            neighbour,
            "the plain neighbour is untouched in `{sql}`"
        );
    }

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// The server trigger rejects a stored value whose bytes have been altered after
/// encryption. The value starts out genuinely encrypted — valid tag, right
/// length — and only one byte inside the signed region is flipped, so nothing
/// about its shape gives it away; the HMAC tag is the only thing that can catch
/// it, and it is caught as the row goes in rather than when it is next read.
#[tokio::test]
async fn kms_trigger_rejects_tampered_value() {
    let Some((key_arn, region)) = live_env() else {
        println!("AWS_KMS_KEY_ARN/DB_HOST not set; skipping KMS integration test");
        return;
    };

    install_crypto_provider();

    let tls = MakeRustlsConnect::new(rustls_config());
    let base_conn = base_conn_str();
    let (plain, plain_join) = plain_connect(&base_conn, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = format!(
        "{base_conn} wrapperPlugins=sqlParser,kmsEncryption \
         encryption_kms_region={region} encryption_metadata_schema={SCHEMA}"
    );
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    insert_typed(&mut client, "tamper", &"a-real-secret".to_string()).await;

    // Read the genuine ciphertext over the plain connection and flip the last
    // byte, which sits inside the HMAC-covered region, so the tag no longer
    // matches what the bytes now hold.
    let mut tampered: Vec<u8> = plain
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&"tamper"],
        )
        .await
        .expect("stored read failed")
        .get(0);
    let last = tampered.len() - 1;
    tampered[last] ^= 0xFF;

    // Writing the tampered bytes back over the plain connection must be refused
    // by the trigger: the value is long enough to look encrypted but no longer
    // verifies.
    let write_back = plain
        .execute(
            &format!("UPDATE {TABLE} SET {COLUMN} = $1 WHERE name = $2"),
            &[&tampered, &"tamper"],
        )
        .await;
    assert!(
        write_back.is_err(),
        "the trigger must reject a tampered ciphertext"
    );

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// The database can verify a stored value's integrity for itself, with pgcrypto
/// and no help from this driver. A value written through the plugin is read back
/// over a plain connection and its HMAC tag is recomputed server-side from the
/// stored `key_storage.hmac_key`; the recomputed tag must equal the tag the
/// payload carries. Because nothing in this check comes from the code under
/// test, it is the strongest available evidence that the stored layout is right.
#[tokio::test]
async fn kms_server_verifies_stored_hmac() {
    let Some((key_arn, region)) = live_env() else {
        println!("AWS_KMS_KEY_ARN/DB_HOST not set; skipping KMS integration test");
        return;
    };

    install_crypto_provider();

    let tls = MakeRustlsConnect::new(rustls_config());
    let base_conn = base_conn_str();
    let (plain, plain_join) = plain_connect(&base_conn, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = format!(
        "{base_conn} wrapperPlugins=sqlParser,kmsEncryption \
         encryption_kms_region={region} encryption_metadata_schema={SCHEMA}"
    );
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    insert_typed(&mut client, "verify", &"integrity-check".to_string()).await;

    // Recompute the tag server-side: the stored tag is the first 32 bytes, and
    // the covered region is everything from byte 33 on, keyed by the column's
    // HMAC key from key_storage. The comparison runs entirely inside pgcrypto.
    let verified: bool = plain
        .query_one(
            &format!(
                "SELECT substring(t.{COLUMN} from 1 for 32) \
                        = hmac(substring(t.{COLUMN} from 33), ks.hmac_key, 'sha256') \
                   FROM {SCHEMA}.{TABLE} t \
                   JOIN {SCHEMA}.encryption_metadata em \
                     ON em.table_name = $1 AND em.column_name = $2 \
                   JOIN {SCHEMA}.key_storage ks ON ks.id = em.key_id \
                  WHERE t.name = $3"
            ),
            &[&TABLE, &COLUMN, &"verify"],
        )
        .await
        .expect("server-side verify query failed")
        .get(0);
    assert!(
        verified,
        "the server must accept the stored value's HMAC tag"
    );

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// Reads the stored ciphertext for `name` over the plain connection and extracts
/// the key id the payload embeds (bytes 32..36, big-endian), which equals the
/// `key_storage.id` the value was written with.
async fn stored_key_id(plain: &tokio_postgres::Client, name: &str) -> u32 {
    let stored: Vec<u8> = plain
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&name],
        )
        .await
        .unwrap_or_else(|e| panic!("stored read of {name} failed: {e}"))
        .get(0);
    assert!(
        stored.len() >= 36,
        "an encrypted payload carries a key id at bytes 32..36, got {} bytes",
        stored.len()
    );
    u32::from_be_bytes([stored[32], stored[33], stored[34], stored[35]])
}

/// Inserts one typed value into the encrypted column under `name`, through the
/// wrapper so the plugin encrypts it.
async fn insert_typed<T>(client: &mut impl AwsGenericClient, name: &str, value: &T)
where
    T: tokio_postgres::types::ToSql + Sync,
{
    client
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
            &[&name, value],
        )
        .await
        .unwrap_or_else(|e| panic!("insert of {name} failed: {e}"));
}

/// Reads the encrypted column for `name` back as `T` through the wrapper, which
/// decrypts and decodes under the stored type marker.
async fn read_typed<T>(client: &mut impl AwsGenericClient, name: &str) -> T
where
    T: for<'a> tokio_postgres::types::FromSql<'a>,
{
    let row = client
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&name],
        )
        .await
        .unwrap_or_else(|e| panic!("read of {name} failed: {e}"));
    row.try_get::<_, T>(COLUMN)
        .unwrap_or_else(|e| panic!("decode of {name} failed: {e}"))
}
