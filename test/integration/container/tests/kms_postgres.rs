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

//! PostgreSQL client-side column encryption (KMS) integration tests.
//!
//! Host/container-driven: these require `TEST_ENV_INFO_JSON` from the Java host
//! for the database endpoint, and a KMS key supplied through `AWS_KMS_KEY_ARN`.
//! A missing env contract is a hard failure (`common::env_info()` panics); a
//! non-PG environment or an absent KMS key is a soft-skip, which libtest reports
//! as PASSED.
//!
//! Provisioning runs over a plain (no-plugin) connection with raw SQL — not the
//! admin utility — so a bug in the utility cannot mask a bug in the read/write
//! path. The enforcement trigger itself is installed through the shipping admin
//! utility. The tests share one demo table and re-provision it per test, so they
//! run single-threaded (`--test-threads=1`).

mod common;

use std::sync::Arc;

use aws_advanced_rust_wrapper_core::Properties;
use aws_advanced_rust_wrapper_core::plugins::kms_encryption::{
    DataKeyCache, EncryptionAlgorithm, EncryptionConfig, KeyManager, KeyMetadata, KeyStorage,
    KeyStorageError, MetadataError, Row as MetadataQueryRow, SchemaName, SchemaQueryExecutor,
    SdkKmsClient, WrapperSchemaExecutor, columns_using_key, initialize_encryption_for_column,
    install_column_trigger, install_enforcement_function, remove_encryption_for_column,
    rotate_data_key,
};
use aws_advanced_rust_wrapper_tokio_postgres::{
    App, AwsGenericClient, Error, Row, ToAwsStatement, TokioDriverDialect, TokioPgClientWrapper,
    connect,
};
use aws_rust_integration_tests::{
    Target, TestDriver, TestEnvironmentFeatures, TestEnvironmentInfo, require_driver,
    require_feature, rustls_config,
};
use aws_sdk_kms::types::DataKeySpec;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use rand::Rng;
use rstest::rstest;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres_rustls::MakeRustlsConnect;

/// The metadata schema the plugin and the provisioning share.
const SCHEMA: &str = "public";
/// The table used by these tests. A dedicated name keeps it clear of other data.
const TABLE: &str = "enc_users_it";
/// The encrypted column.
const COLUMN: &str = "ssn";

/// Everything a KMS case needs: the resolved endpoint, the KMS key ARN, and the
/// region. Returns `None` (a soft-skip) when the tokio-postgres driver is not
/// the one under test, or no KMS key is configured, matching the IAM suite's
/// gating style. These tests connect only through the tokio driver, so they are
/// gated on it even in the sqlx-postgres cell, which shares the PG engine.
fn kms_setup(info: &TestEnvironmentInfo) -> Option<(Target, String, String)> {
    if require_driver(info, TestDriver::TokioPostgres).skip_logged() {
        return None;
    }
    let Ok(key_arn) = std::env::var("AWS_KMS_KEY_ARN") else {
        eprintln!("[skip] AWS_KMS_KEY_ARN is not set; skipping KMS test");
        return None;
    };
    let region = info
        .region
        .clone()
        .expect("region is required when a KMS key is configured");
    let target = Target::from_env_info(info).expect("resolve target");
    Some((target, key_arn, region))
}

/// The base libpq connection string for a plain (no-plugin) connection to the
/// provisioned endpoint.
fn base_conn_str(target: &Target) -> String {
    format!(
        "host={} port={} user={} password={} dbname={} sslmode=require",
        target.host, target.port, target.user, target.password, target.dbname
    )
}

/// The wrapper connection string: the base libpq string plus the plugin chain
/// and encryption properties, with any extra properties appended.
fn wrapper_conn_str(target: &Target, region: &str, extra: &str) -> String {
    wrapper_conn_str_with_plugins(target, region, "sql_parser,kms_encryption", extra)
}

/// Like [`wrapper_conn_str`], with an explicit `wrapper_plugins` list.
fn wrapper_conn_str_with_plugins(
    target: &Target,
    region: &str,
    plugins: &str,
    extra: &str,
) -> String {
    let base = base_conn_str(target);
    let mut conn = format!(
        "{base} wrapper_plugins={plugins} \
         encryption_kms_region={region} encryption_metadata_schema={SCHEMA}"
    );
    if !extra.is_empty() {
        conn.push(' ');
        conn.push_str(extra);
    }
    conn
}

/// Opens a plain `tokio_postgres` connection (no wrapper, no plugin), returning
/// the client and the driver task handle.
async fn plain_connect(
    target: &Target,
    tls: &MakeRustlsConnect,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    let (client, connection) = tokio_postgres::connect(&base_conn_str(target), tls.clone())
        .await
        .expect("plain connect failed");
    let join = tokio::spawn(async move {
        let _ = connection.await;
    });
    (client, join)
}

/// Generates a data key through KMS, stores its wrapped form and a fresh HMAC
/// key, writes the metadata row, and installs the enforcement trigger — all over
/// the plain connection with raw SQL. The demo column is ready for encrypted
/// writes afterwards.
async fn provision(plain: &tokio_postgres::Client, key_arn: &str, region: &str) {
    create_tables(plain).await;

    let key_id = store_data_key(plain, key_arn, region).await;
    configure_column(plain, key_id).await;

    install_trigger(plain).await;
}

/// Points the demo column at `key_id` in `encryption_metadata`.
async fn configure_column(plain: &tokio_postgres::Client, key_id: i32) {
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
}

/// Creates the metadata tables and the demo table, with no key, metadata row or
/// trigger.
async fn create_tables(plain: &tokio_postgres::Client) {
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

/// Best-effort teardown of the test table, its trigger, and the encryption
/// metadata and keys, so each test starts from an unconfigured column with no
/// leftover key rows.
async fn teardown(plain: &tokio_postgres::Client) {
    let _ = plain
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS {SCHEMA}.{TABLE} CASCADE;
             DROP TABLE IF EXISTS {SCHEMA}.encryption_metadata CASCADE;
             DROP TABLE IF EXISTS {SCHEMA}.key_storage CASCADE;"
        ))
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

/// A String value and a NULL round-trip through the wrapper: the value comes
/// back decrypted, the NULL stays NULL, the stored bytes are ciphertext at rest,
/// and the enforcement trigger rejects a direct plaintext write.
#[tokio::test]
async fn kms_round_trip() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));

    // Provision over a plain connection, then keep it for the at-rest checks.
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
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

    // One Option type reads every row of the column: the NULL row and the
    // non-NULL row both decode as Option<String>.
    let rows = client
        .query(
            &format!("SELECT name, {COLUMN} FROM {TABLE} ORDER BY name"),
            &[],
        )
        .await
        .expect("read all failed");
    let values: Vec<(String, Option<String>)> = rows
        .iter()
        .map(|row| {
            (
                row.try_get::<_, String>("name").expect("read name failed"),
                row.try_get::<_, Option<String>>(COLUMN)
                    .expect("read encrypted column as Option<String> failed"),
            )
        })
        .collect();
    assert_eq!(
        values,
        vec![
            ("Alice".to_string(), Some(secret.to_string())),
            ("Bob".to_string(), None),
        ],
        "a NULL row reads None and a non-NULL row reads its value through the same type"
    );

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

/// With the failover plugin in the chain, on either side of the KMS plugin, the
/// connection opens and an encrypted value round-trips. The plugin's metadata
/// connection reuses the chain, so failover must not reject that side connection
/// when the first statement loads the metadata.
#[rstest]
#[case::failover_before_kms("sql_parser,failover,kms_encryption")]
#[case::failover_after_kms("sql_parser,kms_encryption,failover")]
#[tokio::test]
async fn kms_round_trip_with_failover_plugin(#[case] plugins: &str) {
    let info = common::env_info();
    if require_feature(&info, TestEnvironmentFeatures::FailoverSupported).skip_logged() {
        return;
    }
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str_with_plugins(&target, &region, plugins, "");
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    let secret = "333-33-3333";
    client
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
            &[&"Carol", &secret],
        )
        .await
        .expect("encrypted insert failed");

    let decrypted: String = client
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&"Carol"],
        )
        .await
        .expect("read failed")
        .try_get::<_, String>(COLUMN)
        .expect("decrypt failed");
    assert_eq!(
        decrypted, secret,
        "the wrapper must decrypt the stored value"
    );

    // The value reached the server as ciphertext, not plaintext.
    let stored: Vec<u8> = plain
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&"Carol"],
        )
        .await
        .expect("plain read failed")
        .get(0);
    assert!(
        !contains(&stored, secret.as_bytes()),
        "the plaintext must not appear in the stored bytes"
    );

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// Every supported type round-trips through one encrypted column: a value bound
/// as that type is encrypted on write and decoded back to the same type on read,
/// because the type marker travels inside the stored payload. The column is
/// `BYTEA` regardless of the logical type, so the single demo column serves them
/// all.
#[tokio::test]
async fn kms_all_types_round_trip() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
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
/// the data-key cache serves later reads rather than breaking them.
#[tokio::test]
async fn kms_repeated_reads_use_the_cache() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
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
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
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

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    let secret = "123-45-6789".to_string();
    insert_typed(&mut client, "Alice", &secret).await;

    // Shapes that keep the base-column metadata: each decrypts to the plaintext.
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
    // decrypt it. The server computed `length()` over the ciphertext.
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
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;
    // The upsert case targets `name`, so it needs a unique constraint to conflict on.
    plain
        .batch_execute(&format!(
            "ALTER TABLE {SCHEMA}.{TABLE} ADD CONSTRAINT enc_users_it_name_uq UNIQUE (name)"
        ))
        .await
        .expect("add unique(name) failed");

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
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
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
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

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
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

    // A fresh connection picks up the rotated configuration.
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
/// not installed here, since it would reject the legacy plaintext on write.
#[tokio::test]
async fn kms_legacy_plaintext() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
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

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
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
                aws_advanced_rust_wrapper_tokio_postgres::RowError::Encryption(
                    aws_advanced_rust_wrapper_core::plugins::kms_encryption::EncryptionError::HmacVerificationFailed
                )
            ),
            "default mode surfaces an integrity failure, got {err:?}"
        );
    }

    // Unverified mode: the same read returns the stored bytes undecrypted.
    {
        let unverified_conn =
            wrapper_conn_str(&target, &region, "encryption_return_unverified_data=true");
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

/// The enforcement trigger checks a new or changed encrypted value against the
/// column's current key only. After a column is rotated from k1 to k2:
///
/// - an `UPDATE` of a different column on a row holding a k1 payload is
///   accepted, because the encrypted value is unchanged and the trigger skips
///   its check;
/// - a new write from a connection whose metadata still names k1 is rejected,
///   since a value signed with a retired key no longer passes;
/// - after `refresh_encryption_metadata`, that same connection writes under k2
///   and the write is accepted.
///
/// The trigger also rejects a plaintext written directly, without the plugin.
#[tokio::test]
async fn kms_trigger_rotation_tolerance() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;
    // A non-encrypted column to update independently of the encrypted one.
    plain
        .batch_execute(&format!(
            "ALTER TABLE {SCHEMA}.{TABLE} ADD COLUMN note TEXT"
        ))
        .await
        .expect("add note column failed");

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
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
    // accepted by the trigger even though the current key is now k2: the
    // encrypted value is unchanged, so the trigger skips its check.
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

    // The first connection's metadata still names k1, so its next write is
    // signed with the retired key and the trigger rejects it.
    let stale = client
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
            &[&"stale", &"signed-with-k1"],
        )
        .await;
    assert_trigger_rejected(stale, "value signed with the retired key");

    // Refreshing the connection's metadata picks up k2; the same write now
    // passes and its payload names k2.
    client
        .refresh_encryption_metadata()
        .await
        .expect("metadata refresh failed");
    insert_typed(&mut client, "fresh", &"signed-with-k2").await;
    assert_eq!(
        stored_key_id(&plain, "fresh").await,
        k2 as u32,
        "after a refresh the connection writes under k2"
    );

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
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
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
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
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
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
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

/// The client method a case writes and reads through.
#[derive(Clone, Copy, Debug)]
enum EntryPoint {
    Execute,
    Query,
    QueryOne,
    QueryOpt,
}

const ENTRY_POINTS: [EntryPoint; 4] = [
    EntryPoint::Execute,
    EntryPoint::Query,
    EntryPoint::QueryOne,
    EntryPoint::QueryOpt,
];

/// How a case's SQL reaches the server: as text, or as a statement from
/// `prepare` or `prepare_typed`.
#[derive(Clone, Copy, Debug)]
enum StatementForm {
    Unprepared,
    Prepared,
    PreparedTyped,
}

const STATEMENT_FORMS: [StatementForm; 3] = [
    StatementForm::Unprepared,
    StatementForm::Prepared,
    StatementForm::PreparedTyped,
];

/// Runs a write through `method`. The `query*` methods need rows back, so the
/// insert carries `RETURNING id`; exactly one row is expected.
async fn write_through<S>(
    client: &mut impl AwsGenericClient,
    method: EntryPoint,
    statement: &S,
    params: &[&(dyn ToSql + Sync)],
) -> Result<(), Error>
where
    S: ?Sized + ToAwsStatement,
{
    match method {
        EntryPoint::Execute => client.execute(statement, params).await.map(|n| {
            assert_eq!(n, 1, "execute writes one row");
        }),
        EntryPoint::Query => client.query(statement, params).await.map(|rows| {
            assert_eq!(rows.len(), 1, "query returns the inserted row");
        }),
        EntryPoint::QueryOne => client.query_one(statement, params).await.map(|_| ()),
        EntryPoint::QueryOpt => client.query_opt(statement, params).await.map(|row| {
            assert!(row.is_some(), "query_opt returns the inserted row");
        }),
    }
}

/// Reads one row through the row-returning method that matches `method`
/// (`execute` returns no rows, so it reads through `query_one`).
async fn read_through<S>(
    client: &mut impl AwsGenericClient,
    method: EntryPoint,
    statement: &S,
    params: &[&(dyn ToSql + Sync)],
) -> Result<Row, Error>
where
    S: ?Sized + ToAwsStatement,
{
    match method {
        EntryPoint::Execute | EntryPoint::QueryOne => client.query_one(statement, params).await,
        EntryPoint::Query => client.query(statement, params).await.map(|mut rows| {
            assert_eq!(rows.len(), 1, "query returns one row");
            rows.pop().expect("one row")
        }),
        EntryPoint::QueryOpt => client
            .query_opt(statement, params)
            .await
            .map(|row| row.expect("query_opt returns the row")),
    }
}

/// Writes `secret` under `name` through `method` in `form`, then reads it back
/// through the same method and form and returns the decrypted value.
async fn round_trip_through(
    client: &mut impl AwsGenericClient,
    method: EntryPoint,
    form: StatementForm,
    name: &str,
    secret: &str,
) -> String {
    let insert = format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2) RETURNING id");
    let select = format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1");
    let write_params: [&(dyn ToSql + Sync); 2] = [&name, &secret];
    let read_params: [&(dyn ToSql + Sync); 1] = [&name];
    let case = format!("{method:?}/{form:?} ({name})");

    let row = match form {
        StatementForm::Unprepared => {
            write_through(client, method, insert.as_str(), &write_params)
                .await
                .unwrap_or_else(|e| panic!("{case}: write failed: {e}"));
            read_through(client, method, select.as_str(), &read_params).await
        }
        StatementForm::Prepared | StatementForm::PreparedTyped => {
            let (write_stmt, read_stmt) = match form {
                StatementForm::Prepared => {
                    (client.prepare(&insert).await, client.prepare(&select).await)
                }
                _ => (
                    client
                        .prepare_typed(&insert, &[Type::TEXT, Type::BYTEA])
                        .await,
                    client.prepare_typed(&select, &[Type::TEXT]).await,
                ),
            };
            let write_stmt = write_stmt.unwrap_or_else(|e| panic!("{case}: prepare failed: {e}"));
            let read_stmt = read_stmt.unwrap_or_else(|e| panic!("{case}: prepare failed: {e}"));
            write_through(client, method, &write_stmt, &write_params)
                .await
                .unwrap_or_else(|e| panic!("{case}: write failed: {e}"));
            read_through(client, method, &read_stmt, &read_params).await
        }
    };
    row.unwrap_or_else(|e| panic!("{case}: read failed: {e}"))
        .try_get::<_, String>(COLUMN)
        .unwrap_or_else(|e| panic!("{case}: decrypt failed: {e}"))
}

/// Asserts the stored bytes for `name` are ciphertext, read over the plain
/// connection so the wrapper cannot mask a plaintext write.
async fn assert_ciphertext_at_rest(plain: &tokio_postgres::Client, name: &str, secret: &str) {
    let stored: Vec<u8> = plain
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&name],
        )
        .await
        .unwrap_or_else(|e| panic!("plain read of {name} failed: {e}"))
        .get(0);
    assert!(
        stored.len() >= 65 && !contains(&stored, secret.as_bytes()),
        "{name} must be stored as ciphertext"
    );
}

/// Every write and read entry point encrypts and decrypts, on the client and in
/// a transaction, for unprepared SQL and for statements from `prepare` and
/// `prepare_typed`. Each method builds its own terminal closure, so a regression
/// in any one of them would send the plaintext while the other entry points kept
/// passing. The enforcement trigger is installed, so a plaintext write fails the
/// write itself; the plain-connection check catches anything that slips past.
#[tokio::test]
async fn kms_every_entry_point_round_trips() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    for form in STATEMENT_FORMS {
        for method in ENTRY_POINTS {
            let name = format!("client-{method:?}-{form:?}");
            let secret = format!("secret-{name}");
            let read = round_trip_through(&mut client, method, form, &name, &secret).await;
            assert_eq!(read, secret, "{name} must decrypt to the written value");
            assert_ciphertext_at_rest(&plain, &name, &secret).await;

            let name = format!("tx-{method:?}-{form:?}");
            let secret = format!("secret-{name}");
            let mut tx = client.transaction().await.expect("begin failed");
            let read = round_trip_through(&mut tx, method, form, &name, &secret).await;
            tx.commit().await.expect("commit failed");
            assert_eq!(read, secret, "{name} must decrypt to the written value");
            assert_ciphertext_at_rest(&plain, &name, &secret).await;
        }
    }

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// With `encryption_write_mapping=annotations_only` a parameter is encrypted only
/// when an `/*@encrypt:...*/` annotation names its column, so these writes fail
/// unless the annotation is honoured. Each accepted form (plain, schema-qualified,
/// alias-qualified, bare) is checked both unprepared and prepared, and in an
/// `UPDATE` through an alias. An annotation that names no configured column, and
/// a statement with no annotation, leave the value unencrypted; the write is then
/// refused and no row is stored.
#[tokio::test]
async fn kms_annotations_drive_encryption() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str(
        &target,
        &region,
        "encryption_write_mapping=annotations_only",
    );
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    let accepted = [
        (
            "plain",
            format!(
                "INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, /*@encrypt:{TABLE}.{COLUMN}*/ $2)"
            ),
        ),
        (
            "schema",
            format!(
                "INSERT INTO {SCHEMA}.{TABLE} (name, {COLUMN}) \
                 VALUES ($1, /*@encrypt:{SCHEMA}.{TABLE}.{COLUMN}*/ $2)"
            ),
        ),
        (
            "alias",
            format!(
                "INSERT INTO {TABLE} AS u (name, {COLUMN}) VALUES ($1, /*@encrypt:u.{COLUMN}*/ $2)"
            ),
        ),
        (
            "bare",
            format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, /*@encrypt:{COLUMN}*/ $2)"),
        ),
    ];
    for (label, sql) in &accepted {
        let name = format!("ann-{label}");
        let secret = format!("secret-{name}");
        client
            .execute(sql.as_str(), &[&name, &secret])
            .await
            .unwrap_or_else(|e| panic!("{label} annotation write failed: {e}"));
        assert_eq!(read_typed::<String>(&mut client, &name).await, secret);
        assert_ciphertext_at_rest(&plain, &name, &secret).await;

        // The same annotated SQL through a prepared statement.
        let name = format!("ann-{label}-prepared");
        let secret = format!("secret-{name}");
        let statement = client
            .prepare(sql)
            .await
            .unwrap_or_else(|e| panic!("{label} annotated prepare failed: {e}"));
        client
            .execute(&statement, &[&name, &secret])
            .await
            .unwrap_or_else(|e| panic!("{label} prepared annotation write failed: {e}"));
        assert_eq!(read_typed::<String>(&mut client, &name).await, secret);
        assert_ciphertext_at_rest(&plain, &name, &secret).await;
    }

    // An UPDATE through an alias: the annotation names the alias, not the table.
    client
        .execute(
            &format!(
                "UPDATE {TABLE} u SET {COLUMN} = /*@encrypt:u.{COLUMN}*/ $1 WHERE u.name = $2"
            ),
            &[&"updated-secret", &"ann-plain"],
        )
        .await
        .expect("alias-annotated update failed");
    assert_eq!(
        read_typed::<String>(&mut client, "ann-plain").await,
        "updated-secret"
    );
    assert_ciphertext_at_rest(&plain, "ann-plain", "updated-secret").await;

    // A value whose annotation names no configured column, and a value with no
    // annotation at all, are not encrypted by the plugin under annotations_only.
    // The write goes out as the plaintext bytes we passed. These assert the
    // plugin's non-encryption directly, reading the stored bytes back rather
    // than relying on the trigger (the trigger's own rejection of plaintext is
    // covered by kms_round_trip and kms_unlisted_column_writes_rely_on_the_trigger).
    // The enforcement trigger is removed first so the unencrypted write lands.
    plain
        .batch_execute(&format!(
            "DROP TRIGGER IF EXISTS {TABLE}_{COLUMN}_encrypted ON {SCHEMA}.{TABLE}"
        ))
        .await
        .expect("drop trigger failed");
    let not_encrypted = [
        (
            "unknown-column",
            format!(
                "INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, /*@encrypt:{TABLE}.nope*/ $2)"
            ),
        ),
        (
            "no-annotation",
            format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
        ),
    ];
    for (label, sql) in &not_encrypted {
        let name = format!("ann-{label}");
        let plaintext = b"plaintext-value".to_vec();
        client
            .execute(sql.as_str(), &[&name, &plaintext])
            .await
            .unwrap_or_else(|e| panic!("{label}: unannotated write failed: {e}"));
        let stored: Vec<u8> = plain
            .query_one(
                &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
                &[&name],
            )
            .await
            .expect("stored read failed")
            .get(0);
        assert_eq!(
            stored, plaintext,
            "{label}: the plugin must not encrypt a value with no usable annotation"
        );
    }

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// The simple-query guard refuses a query that names an encrypted table, because
/// the simple protocol cannot describe its result and the column would come back
/// as ciphertext. The guard runs ahead of the plugin pipeline, so it loads the
/// metadata itself: on a fresh connection the first statement must already be
/// checked against the loaded index, not an empty one. Queries that name no
/// encrypted table are allowed.
#[tokio::test]
async fn kms_simple_query_guard() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
    let app = App::new();
    let select_encrypted = format!("SELECT {COLUMN} FROM {TABLE}");

    // The very first statement on a new connection is a refused simple query.
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");
    let err = client
        .simple_query(&select_encrypted)
        .await
        .expect_err("the first simple query on an encrypted table must be refused");
    assert!(
        matches!(
            err,
            Error::Encryption(
                aws_advanced_rust_wrapper_core::plugins::kms_encryption::EncryptionError::ResultNotDescribable
            )
        ),
        "expected ResultNotDescribable, got {err:?}"
    );

    // Still refused once the connection is warm, and also through a transaction.
    client
        .simple_query(&select_encrypted)
        .await
        .expect_err("a later simple query on an encrypted table must be refused");
    {
        let mut tx = client.transaction().await.expect("begin failed");
        tx.simple_query(&select_encrypted)
            .await
            .expect_err("a simple query in a transaction must be refused");
        tx.rollback().await.expect("rollback failed");
    }

    // Queries that name no encrypted table pass, including on a fresh connection.
    let mut fresh = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("second wrapper connect failed");
    fresh
        .simple_query("SELECT 1")
        .await
        .expect("SELECT 1 must be allowed");
    fresh
        .simple_query("SHOW server_version")
        .await
        .expect("SHOW must be allowed");

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// A plain-connection [`KeyStorage`] so the admin utility can be exercised
/// without the wrapper's metadata connection.
struct PlainKeyStorage<'a> {
    client: &'a tokio_postgres::Client,
}

impl KeyStorage for PlainKeyStorage<'_> {
    async fn insert_key(&self, meta: &KeyMetadata) -> Result<i32, KeyStorageError> {
        let row = self
            .client
            .query_one(
                &format!(
                    "INSERT INTO {SCHEMA}.key_storage \
                     (key_id, name, master_key_arn, encrypted_data_key, hmac_key, key_spec, \
                      last_used_at) \
                     VALUES ($1, $2, $3, $4, $5, $6, now()) RETURNING id"
                ),
                &[
                    &meta.key_id,
                    &meta.key_name,
                    &meta.master_key_arn,
                    &meta.encrypted_data_key,
                    &meta.hmac_key.as_slice(),
                    &meta.key_spec,
                ],
            )
            .await
            .map_err(|e| KeyStorageError::new(e.to_string()))?;
        Ok(row.get::<_, i32>(0))
    }

    async fn get_key_by_id(&self, _id: i32) -> Result<Option<KeyMetadata>, KeyStorageError> {
        unimplemented!("the admin utility only inserts keys")
    }

    async fn touch_key(&self, _key_id: &str) -> Result<(), KeyStorageError> {
        unimplemented!("the admin utility only inserts keys")
    }
}

/// The shipped admin utility provisions, rotates and removes a column's
/// encryption against a real server, through the shipped schema executor. The
/// other tests provision with raw SQL, so this is the only live coverage of the
/// admin SQL and of how the executor passes its parameters.
///
/// Each step is checked through the wrapper: after `initialize`, a write
/// encrypts under the new key; after `rotate`, a refreshed connection writes
/// under the new key and the old value still reads; after `remove`, the column
/// is no longer configured, so the trigger refuses the plaintext write.
#[tokio::test]
async fn kms_admin_utility_round_trip() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    create_tables(&plain).await;

    let sdk_config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(region.clone()))
        .load()
        .await;
    // The default cache and retry settings, as the plugin resolves them.
    let config = EncryptionConfig::from_properties(&Properties::new(), |_| Some(region.clone()))
        .expect("default encryption config");
    let mut keys = KeyManager::new(
        SdkKmsClient::from_conf(&sdk_config, None),
        PlainKeyStorage { client: &plain },
        DataKeyCache::new(
            config.data_key_cache_max_size,
            config.data_key_cache_expiration,
        ),
        config.key_management_max_retries,
        config.key_management_retry_backoff_base,
    );
    let schema = SchemaName::new(SCHEMA).expect("valid schema");
    // The shipped schema executor, as the admin utility runs in production.
    let admin_conn = TokioPgClientWrapper::connect(&base_conn_str(&target), tls.clone())
        .await
        .expect("admin connect failed");
    let mut exec =
        WrapperSchemaExecutor::new(admin_conn, Arc::new(TokioDriverDialect::new(tls.clone())));

    // Initialize: a new data key, a metadata row, then the trigger.
    let k1 = initialize_encryption_for_column(
        &mut keys,
        &mut exec,
        &schema,
        TABLE,
        COLUMN,
        &key_arn,
        EncryptionAlgorithm::Aes256Gcm,
    )
    .await
    .expect("initialize failed");
    install_trigger(&plain).await;

    // Initializing an already-configured column is refused.
    initialize_encryption_for_column(
        &mut keys,
        &mut exec,
        &schema,
        TABLE,
        COLUMN,
        &key_arn,
        EncryptionAlgorithm::Aes256Gcm,
    )
    .await
    .expect_err("re-initializing a configured column must be refused");

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");
    insert_typed(&mut client, "pre", &"written-under-k1").await;
    assert_eq!(stored_key_id(&plain, "pre").await, k1 as u32);

    // Rotate, keeping the same master key.
    let k2 = rotate_data_key(&mut keys, &mut exec, &schema, TABLE, COLUMN, None)
        .await
        .expect("rotate failed");
    assert_ne!(k2, k1, "rotation produces a new key_storage row");
    assert_eq!(
        columns_using_key(&mut exec, &schema, k2)
            .await
            .expect("columns_using_key failed"),
        vec![format!("{TABLE}.{COLUMN}")]
    );
    assert!(
        columns_using_key(&mut exec, &schema, k1)
            .await
            .expect("columns_using_key failed")
            .is_empty(),
        "no column uses the retired key"
    );

    client
        .refresh_encryption_metadata()
        .await
        .expect("metadata refresh failed");
    insert_typed(&mut client, "post", &"written-under-k2").await;
    assert_eq!(stored_key_id(&plain, "post").await, k2 as u32);
    assert_eq!(
        read_typed::<String>(&mut client, "pre").await,
        "written-under-k1",
        "a value written before rotation stays readable"
    );

    // Remove: the column is no longer configured, so the wrapper sends the
    // plaintext and the trigger refuses it.
    assert!(
        remove_encryption_for_column(&mut exec, &schema, TABLE, COLUMN)
            .await
            .expect("remove failed"),
        "remove reports that it deleted the configuration"
    );
    assert!(
        !remove_encryption_for_column(&mut exec, &schema, TABLE, COLUMN)
            .await
            .expect("second remove failed"),
        "a second remove finds nothing to delete"
    );
    client
        .refresh_encryption_metadata()
        .await
        .expect("metadata refresh failed");
    let result = client
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
            &[&"after-remove", &b"plaintext".to_vec()],
        )
        .await;
    assert_trigger_rejected(result, "after remove");

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// With `encryption_metadata_cache_enabled=false`, every statement reloads the
/// metadata, so a column configured after the connection opened is encrypted on
/// the very next write with no refresh call. The column starts unconfigured and
/// without a trigger, so the first write stores plaintext.
#[tokio::test]
async fn kms_disabled_metadata_cache_reloads_each_statement() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    create_tables(&plain).await;

    let wrapper_conn =
        wrapper_conn_str(&target, &region, "encryption_metadata_cache_enabled=false");
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    // Not configured yet: the value is stored as written.
    client
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}) VALUES ($1, $2)"),
            &[&"before", &b"stored-as-is".to_vec()],
        )
        .await
        .expect("write before configuration failed");
    let stored: Vec<u8> = plain
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&"before"],
        )
        .await
        .expect("plain read failed")
        .get(0);
    assert_eq!(
        stored, b"stored-as-is",
        "an unconfigured column is not encrypted"
    );

    // Configure the column behind the connection's back.
    let key_id = store_data_key(&plain, &key_arn, &region).await;
    configure_column(&plain, key_id).await;

    // The next statement reloads and encrypts, with no refresh call.
    let secret = "configured-after-connect";
    insert_typed(&mut client, "after", &secret).await;
    assert_ciphertext_at_rest(&plain, "after", secret).await;
    assert_eq!(stored_key_id(&plain, "after").await, key_id as u32);
    assert_eq!(read_typed::<String>(&mut client, "after").await, secret);

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// The plugin lets a write run when it cannot list the write's target columns
/// (`INSERT ... SELECT`, `DEFAULT VALUES`), relying on the enforcement trigger to
/// reject any plaintext that reaches an encrypted column. Plaintext copied in
/// from another table is rejected and nothing is stored; writes that never touch
/// the encrypted column succeed; an annotation lets a parameter in an
/// `INSERT ... SELECT` be encrypted. The rejection is an ordinary error: the
/// connection stays usable, and a transaction it aborts recovers with rollback.
#[tokio::test]
async fn kms_unlisted_column_writes_rely_on_the_trigger() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    let _ = plain
        .batch_execute(&format!("DROP TABLE IF EXISTS {SCHEMA}.enc_staging_it"))
        .await;
    provision(&plain, &key_arn, &region).await;
    plain
        .batch_execute(&format!(
            "CREATE TABLE {SCHEMA}.enc_staging_it (name TEXT, {COLUMN} BYTEA);
             INSERT INTO {SCHEMA}.enc_staging_it VALUES ('copied', 'plain-ssn'::bytea);"
        ))
        .await
        .expect("create staging failed");

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    let count = |name: &'static str| {
        let plain = &plain;
        async move {
            plain
                .query_one(
                    &format!("SELECT count(*) FROM {TABLE} WHERE name = $1"),
                    &[&name],
                )
                .await
                .expect("count failed")
                .get::<_, i64>(0)
        }
    };

    // Plaintext copied from another table reaches the encrypted column.
    let copy_plaintext = format!(
        "INSERT INTO {TABLE} (name, {COLUMN}) SELECT name, {COLUMN} FROM {SCHEMA}.enc_staging_it"
    );
    let result = client.execute(copy_plaintext.as_str(), &[]).await;
    assert_trigger_rejected(result, "plaintext copied by INSERT ... SELECT");
    assert_eq!(count("copied").await, 0, "no plaintext row is stored");

    // The connection is still usable after the rejection.
    insert_typed(&mut client, "after-reject", &"still-works").await;
    assert_eq!(
        read_typed::<String>(&mut client, "after-reject").await,
        "still-works"
    );

    // Writes that never touch the encrypted column succeed.
    client
        .execute(
            format!(
                "INSERT INTO {TABLE} (name) SELECT name || '-name-only' FROM {SCHEMA}.enc_staging_it"
            )
            .as_str(),
            &[],
        )
        .await
        .expect("an INSERT ... SELECT that skips the encrypted column must succeed");
    assert_eq!(count("copied-name-only").await, 1);
    client
        .execute(format!("INSERT INTO {TABLE} DEFAULT VALUES").as_str(), &[])
        .await
        .expect("INSERT ... DEFAULT VALUES must succeed");

    // An annotated parameter in an INSERT ... SELECT is encrypted.
    let secret = "annotated-select";
    client
        .execute(
            format!(
                "INSERT INTO {TABLE} (name, {COLUMN}) \
                 SELECT $1::text, /*@encrypt:{TABLE}.{COLUMN}*/ $2::bytea"
            )
            .as_str(),
            &[&"annotated", &secret],
        )
        .await
        .expect("annotated INSERT ... SELECT failed");
    assert_ciphertext_at_rest(&plain, "annotated", secret).await;
    assert_eq!(read_typed::<String>(&mut client, "annotated").await, secret);

    // Inside a transaction the rejection aborts it; rollback recovers.
    {
        let mut tx = client.transaction().await.expect("begin failed");
        let result = tx.execute(copy_plaintext.as_str(), &[]).await;
        assert_trigger_rejected(result, "plaintext copy inside a transaction");
        tx.rollback()
            .await
            .expect("rollback after rejection failed");
    }
    assert_eq!(
        count("copied").await,
        0,
        "the aborted transaction stored nothing"
    );
    insert_typed(&mut client, "after-rollback", &"recovered").await;
    assert_eq!(
        read_typed::<String>(&mut client, "after-rollback").await,
        "recovered"
    );

    let _ = plain
        .batch_execute(&format!("DROP TABLE IF EXISTS {SCHEMA}.enc_staging_it"))
        .await;
    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// Asserts a write was rejected by the server with the enforcement trigger's
/// SQLSTATE (`P0001`, a PL/pgSQL `RAISE EXCEPTION`). A client-side failure, such
/// as a type mismatch, carries no SQLSTATE and fails this check, so the trigger
/// must actually have run.
fn assert_trigger_rejected<T: std::fmt::Debug>(result: Result<T, Error>, case: &str) {
    match result {
        Err(Error::Driver(e)) => assert_eq!(
            e.info.sql_state.as_deref(),
            Some("P0001"),
            "{case}: expected the trigger's rejection, got {e}"
        ),
        other => panic!("{case}: expected the trigger to reject the write, got {other:?}"),
    }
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

/// A second encrypted column, keyed independently of the first, so one row holds
/// two encrypted values under two different data keys. A single INSERT writes
/// both, and a single SELECT reads both back decrypted, exercising more than one
/// mapped column per statement and more than one current key per result.
#[tokio::test]
async fn kms_multiple_encrypted_columns_one_row() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };
    const COLUMN2: &str = "dob";

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    // Add a second encrypted column with its own data key and metadata row, then
    // install the trigger on it too.
    plain
        .batch_execute(&format!(
            "ALTER TABLE {SCHEMA}.{TABLE} ADD COLUMN {COLUMN2} BYTEA"
        ))
        .await
        .expect("add second column failed");
    let key2 = store_data_key(&plain, &key_arn, &region).await;
    plain
        .execute(
            &format!(
                "INSERT INTO {SCHEMA}.encryption_metadata \
                 (table_name, column_name, encryption_algorithm, key_id) \
                 VALUES ($1, $2, 'AES-256-GCM', $3) ON CONFLICT DO NOTHING"
            ),
            &[&TABLE, &COLUMN2, &key2],
        )
        .await
        .expect("insert second metadata row failed");
    {
        let schema = SchemaName::new(SCHEMA).expect("valid schema");
        let mut exec = PlainExecutor { client: &plain };
        install_column_trigger(&mut exec, &schema, TABLE, COLUMN2)
            .await
            .expect("install second column trigger failed");
    }

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    // One INSERT writes both encrypted columns, each annotated to its own column
    // so the plugin encrypts both.
    let ssn = "111-22-3333";
    let dob = "1980-07-04";
    client
        .execute(
            &format!("INSERT INTO {TABLE} (name, {COLUMN}, {COLUMN2}) VALUES ($1, $2, $3)"),
            &[&"two-cols", &ssn, &dob],
        )
        .await
        .expect("two-column insert failed");

    // One SELECT reads both back; each decrypts under its own key.
    let row = client
        .query_one(
            &format!("SELECT {COLUMN}, {COLUMN2} FROM {TABLE} WHERE name = $1"),
            &[&"two-cols"],
        )
        .await
        .expect("two-column read failed");
    assert_eq!(
        row.try_get::<_, String>(COLUMN)
            .expect("decrypt ssn failed"),
        ssn,
        "the first encrypted column decrypts"
    );
    assert_eq!(
        row.try_get::<_, String>(COLUMN2)
            .expect("decrypt dob failed"),
        dob,
        "the second encrypted column decrypts under its own key"
    );

    // The two columns were written under two distinct keys.
    let id1 = stored_key_id(&plain, "two-cols").await;
    let stored2: Vec<u8> = plain
        .query_one(
            &format!("SELECT {COLUMN2} FROM {TABLE} WHERE name = $1"),
            &[&"two-cols"],
        )
        .await
        .expect("plain read of second column failed")
        .get(0);
    let id2 = u32::from_be_bytes([stored2[32], stored2[33], stored2[34], stored2[35]]);
    assert_ne!(
        id1, id2,
        "each encrypted column must carry its own key id ({id1} vs {id2})"
    );
    assert_eq!(
        id2, key2 as u32,
        "the second column uses its configured key"
    );

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// A genuinely encrypted value whose signed region has one byte flipped, stored
/// with the trigger absent so it reaches the read path. Unlike the 16-byte
/// legacy case, this value is the right length and carries a real key id, so it
/// passes the length check and the key-id lookup and fails only at the HMAC
/// check. The default read surfaces that integrity failure; with
/// `encryption_return_unverified_data=true` the same read returns the stored
/// bytes undecrypted.
#[tokio::test]
async fn kms_unverifiable_value_without_trigger() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    // Write a real encrypted value, then read its ciphertext back over the plain
    // connection.
    insert_typed(&mut client, "unverifiable", &"a-real-secret".to_string()).await;
    let mut tampered: Vec<u8> = plain
        .query_one(
            &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
            &[&"unverifiable"],
        )
        .await
        .expect("stored read failed")
        .get(0);

    // Flip the last byte (inside the HMAC-covered region) and store it with the
    // trigger absent, so the altered value survives on disk and reaches reads.
    plain
        .batch_execute(&format!(
            "DROP TRIGGER IF EXISTS \"{TABLE}_{COLUMN}_encrypted\" ON {SCHEMA}.{TABLE}"
        ))
        .await
        .ok();
    let last = tampered.len() - 1;
    tampered[last] ^= 0xFF;
    plain
        .execute(
            &format!("UPDATE {TABLE} SET {COLUMN} = $1 WHERE name = $2"),
            &[&tampered, &"unverifiable"],
        )
        .await
        .expect("store tampered value failed");

    // Default mode: the read fails the HMAC check rather than the length check.
    {
        let mut c = connect(&app, &wrapper_conn, tls.clone())
            .await
            .expect("default-mode connect failed");
        let err = c
            .query_one(
                &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
                &[&"unverifiable"],
            )
            .await
            .expect("read failed")
            .try_get::<_, String>(COLUMN)
            .expect_err("a tampered value must not read back cleanly in default mode");
        assert!(
            matches!(
                err,
                aws_advanced_rust_wrapper_tokio_postgres::RowError::Encryption(
                    aws_advanced_rust_wrapper_core::plugins::kms_encryption::EncryptionError::HmacVerificationFailed
                )
            ),
            "default mode surfaces an HMAC failure, got {err:?}"
        );
    }

    // Unverified mode: the same read returns the stored (tampered) bytes.
    {
        let unverified_conn =
            wrapper_conn_str(&target, &region, "encryption_return_unverified_data=true");
        let mut c = connect(&app, &unverified_conn, tls.clone())
            .await
            .expect("unverified-mode connect failed");
        let got: Vec<u8> = c
            .query_one(
                &format!("SELECT {COLUMN} FROM {TABLE} WHERE name = $1"),
                &[&"unverifiable"],
            )
            .await
            .expect("read failed")
            .try_get::<_, Vec<u8>>(COLUMN)
            .expect("unverified mode returns the stored bytes");
        assert_eq!(
            got, tampered,
            "unverified mode returns the stored bytes unchanged"
        );
    }

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// The replay case the v2 trigger protects against: after a column is rotated
/// from k1 to k2, an UPDATE that copies another row's pre-rotation (k1)
/// ciphertext into the column is rejected, because the moved value is signed
/// with a retired key rather than the column's current one.
#[tokio::test]
async fn kms_update_to_retired_key_ciphertext_rejected() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    // Two rows written under k1: a donor to copy from, and a target to overwrite.
    insert_typed(&mut client, "donor", &"donor-secret").await;
    insert_typed(&mut client, "target", &"target-secret").await;
    let k1 = stored_key_id(&plain, "donor").await;

    // Rotate the column to k2, keeping the k1 key_storage row.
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
    assert_ne!(k1, k2 as u32, "rotation must change the key id");

    // Copy the donor's k1 ciphertext into the target row over the plain
    // connection. The moved value is signed with the retired k1, so the trigger,
    // which checks against the current key k2, rejects it.
    let replay = plain
        .execute(
            &format!(
                "UPDATE {TABLE} SET {COLUMN} = (SELECT {COLUMN} FROM {TABLE} WHERE name = 'donor') \
                 WHERE name = 'target'"
            ),
            &[],
        )
        .await;
    assert!(
        replay.is_err(),
        "the trigger must reject an UPDATE that replays a retired-key ciphertext"
    );

    // The target row still holds its original value.
    let mut reader = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("reader connect failed");
    assert_eq!(
        read_typed::<String>(&mut reader, "target").await,
        "target-secret",
        "the rejected replay left the target row unchanged"
    );

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// A documented footgun: an equality predicate on the encrypted column compares
/// against the randomised ciphertext at rest, not the plaintext, so a search by
/// plaintext value matches nothing. It returns zero rows rather than erroring,
/// which is the behaviour users will hit when they try to look a row up by its
/// encrypted value.
#[tokio::test]
async fn kms_equality_search_on_encrypted_column_finds_nothing() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    let secret = "search-me";
    insert_typed(&mut client, "searchable", &secret).await;

    // A lookup by plaintext value compares the bound parameter against stored
    // ciphertext and matches nothing. The parameter is annotated so the plugin
    // encrypts it before the comparison, mirroring how a user would write it.
    let rows = client
        .query(
            &format!(
                "SELECT name FROM {TABLE} WHERE {COLUMN} = /*@encrypt:{TABLE}.{COLUMN}*/ $1::bytea"
            ),
            &[&secret],
        )
        .await
        .expect("equality search must not error");
    assert!(
        rows.is_empty(),
        "an equality search on the encrypted column returns no rows, got {}",
        rows.len()
    );

    // The row is still there and still reads back correctly by its name.
    assert_eq!(
        read_typed::<String>(&mut client, "searchable").await,
        secret
    );

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}

/// A `false` boolean round-trips through an encrypted column, alongside the
/// `true` case `kms_all_types_round_trip` already covers. The type marker rides
/// inside the payload, so the value decodes back to `bool` with its original
/// value.
#[tokio::test]
async fn kms_bool_false_round_trip() {
    let info = common::env_info();
    let Some((target, key_arn, region)) = kms_setup(&info) else {
        return;
    };

    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let (plain, plain_join) = plain_connect(&target, &tls).await;
    teardown(&plain).await;
    provision(&plain, &key_arn, &region).await;

    let wrapper_conn = wrapper_conn_str(&target, &region, "");
    let app = App::new();
    let mut client = connect(&app, &wrapper_conn, tls.clone())
        .await
        .expect("wrapper connect failed");

    insert_typed(&mut client, "bool_false", &false).await;
    assert!(
        !read_typed::<bool>(&mut client, "bool_false").await,
        "a false boolean round-trips as false"
    );

    teardown(&plain).await;
    drop(plain);
    let _ = plain_join.await;
}
