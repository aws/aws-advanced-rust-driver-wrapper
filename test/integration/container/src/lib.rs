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

//! Shared harness for the AWS Advanced Rust Driver Wrapper integration tests.
//!
//! The Java host runner provisions a database environment, serializes a
//! `TestEnvironmentInfo` to JSON, and passes it to this container via the
//! `TEST_ENV_INFO_JSON` environment variable. The integration tests in `tests/`
//! (separate crates) `use` this library to read that contract and connect to the
//! provisioned database through the wrapper crates under test.

use std::io::BufReader;
use std::sync::Arc;

use aws_advanced_rust_driver_wrapper_core::connection_props::encode_userinfo;
use rustls::crypto::ring;
use rustls::{ClientConfig, RootCertStore};
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_postgres::tls::MakeTlsConnect;

pub mod aurora_util;
pub mod toxiproxy;

// ===== Host <-> container contract (TEST_ENV_INFO_JSON) =====
//
// These structs deserialize the JSON the Java host emits. The host serializes
// with Jackson, whose getters produce camelCase keys, so every struct uses
// `#[serde(rename_all = "camelCase")]`. Unknown fields are ignored by default,
// so we only model the subset the tests need (the host sends many more fields:
// AWS creds, telemetry, the RDS endpoint, etc.).
//
// Field names verified against the Java host model classes
// (`test/integration/host/src/test/java/integration/host/Test*.java`).

/// Top-level environment info passed from the host.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestEnvironmentInfo {
    /// The request that produced this environment (engine, deployment, features).
    pub request: TestEnvironmentRequest,
    /// AWS region the database was provisioned in. `None` for deployments the host
    /// does not provision in AWS (e.g. `DOCKER`), where it is emitted as JSON
    /// `null` — the host serializes with a bare `ObjectMapper`, so the key is
    /// always present.
    #[serde(default)]
    pub region: Option<String>,
    /// Database user configured for IAM authentication. Set only when the `IAM`
    /// feature is enabled; `None` otherwise.
    #[serde(default)]
    pub iam_username: Option<String>,
    /// Primary (non-proxied) database connection info.
    pub database_info: TestDatabaseInfo,
    /// Toxiproxy-fronted connection info. Present only when the
    /// `NETWORK_OUTAGES_ENABLED` feature is set; `None` otherwise.
    #[serde(default)]
    pub proxy_database_info: Option<TestProxyDatabaseInfo>,
    /// Blue/Green deployment identifier. Present only when the
    /// `BLUE_GREEN_DEPLOYMENT` feature is set.
    #[serde(default)]
    pub blue_green_deployment_id: Option<String>,
    /// RDS cluster/database identifier, used as the `DBClusterIdentifier` for
    /// RDS SDK calls (e.g. triggering a failover). `None` for deployments the
    /// host does not provision in AWS.
    #[serde(default)]
    pub rds_db_name: Option<String>,
    /// AWS credentials passed from the host runner.
    #[serde(default)]
    pub aws_access_key_id: Option<String>,
    #[serde(default)]
    pub aws_secret_access_key: Option<String>,
    #[serde(default)]
    pub aws_session_token: Option<String>,
}

/// Describes the shape of the provisioned environment.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestEnvironmentRequest {
    pub engine: DatabaseEngine,
    pub deployment: DatabaseEngineDeployment,
    /// Enabled test features (network outages, IAM, etc.).
    #[serde(default)]
    pub features: std::collections::HashSet<TestEnvironmentFeatures>,
    #[serde(default)]
    pub num_of_instances: u32,
}

/// Database engine family. Serialized by the host as SCREAMING_SNAKE_CASE
/// (Java enum `name()`), e.g. `"PG"`, `"MYSQL"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DatabaseEngine {
    Pg,
    Mysql,
}

/// How the database is deployed. Serialized as SCREAMING_SNAKE_CASE
/// (Java enum `name()`), e.g. `"AURORA"`, `"RDS_MULTI_AZ_CLUSTER"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DatabaseEngineDeployment {
    Docker,
    Rds,
    RdsMultiAzCluster,
    RdsMultiAzInstance,
    Aurora,
}

/// Test-environment feature flags. Serialized as SCREAMING_SNAKE_CASE.
/// We model the full set the host can emit so unknown-variant deserialization
/// never fails; only a few are used by the connectivity tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TestEnvironmentFeatures {
    Iam,
    SecretsManager,
    FailoverSupported,
    NetworkOutagesEnabled,
    AwsCredentialsEnabled,
    Performance,
    SkipTokioPostgresDriverTests,
    SkipSqlxPostgresDriverTests,
    SkipSqlxMysqlDriverTests,
    TelemetryTracesEnabled,
    TelemetryMetricsEnabled,
    BlueGreenDeployment,
}

/// Primary database connection info.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestDatabaseInfo {
    pub username: String,
    pub password: String,
    pub default_db_name: String,
    /// Cluster (writer) endpoint. `None` for deployments without a cluster
    /// endpoint (e.g. `RDS_MULTI_AZ_INSTANCE`); the host emits JSON `null`.
    #[serde(default)]
    pub cluster_endpoint: Option<String>,
    #[serde(default)]
    pub cluster_endpoint_port: u16,
    /// Cluster read-only (reader) endpoint. `None` when the deployment has no
    /// reader endpoint (same deployments as above).
    #[serde(default)]
    pub cluster_read_only_endpoint: Option<String>,
    #[serde(default)]
    pub cluster_read_only_endpoint_port: u16,
    /// Shared DNS suffix for instance endpoints (e.g.
    /// `xyz.us-east-2.rds.amazonaws.com`). Combined with a `?` placeholder to
    /// build the `clusterInstanceHostPattern`. `None` when the host did not set
    /// it (e.g. Docker).
    #[serde(default)]
    pub instance_endpoint_suffix: Option<String>,
    /// Port shared by instance endpoints. For the proxied database info this is
    /// the Toxiproxy listen port.
    #[serde(default)]
    pub instance_endpoint_port: u16,
    /// Per-instance endpoints, in the order the host discovered them. NOT
    /// ordered writer-first — the host does no reordering, so a test that needs
    /// the writer must resolve it through the RDS API
    /// ([`aurora_util::AuroraTestUtility::writer_instance_id`]).
    #[serde(default)]
    pub instances: Vec<TestInstanceInfo>,
}

/// A single database instance's endpoint.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestInstanceInfo {
    pub instance_id: String,
    pub host: String,
    pub port: u16,
}

/// Proxied (Toxiproxy) connection info. Extends `TestDatabaseInfo` with the
/// Toxiproxy control port. The Java `TestProxyDatabaseInfo extends
/// TestDatabaseInfo`, so Jackson emits all the base fields plus `controlPort`;
/// `#[serde(flatten)]` reproduces that inheritance on the Rust side.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestProxyDatabaseInfo {
    #[serde(flatten)]
    pub database_info: TestDatabaseInfo,
    pub control_port: u16,
}

impl TestEnvironmentInfo {
    /// Read and parse `TEST_ENV_INFO_JSON` (the host/container contract).
    pub fn from_env() -> Result<Self, BoxError> {
        let raw = std::env::var("TEST_ENV_INFO_JSON")
            .map_err(|_| "TEST_ENV_INFO_JSON environment variable is not set")?;
        let info: TestEnvironmentInfo = serde_json::from_str(&raw)?;
        Ok(info)
    }

    /// Whether a given feature is enabled in this environment.
    pub fn has_feature(&self, feature: TestEnvironmentFeatures) -> bool {
        self.request.features.contains(&feature)
    }
}

// ===== Connection target resolution =====

/// Convenience error alias for harness helpers.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// RDS CA bundle, bind-mounted into the container at run time by the Java host
/// runner (see `ContainerHelper.createTestContainer`). Kept outside /app so the
/// workspace bind-mount does not shadow it.
pub const RDS_CA_BUNDLE: &str = "/certs/rds-ca-rsa2048-g1.pem";

/// The connection parameters a test needs to reach one database endpoint.
#[derive(Debug, Clone)]
pub struct Target {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub dbname: String,
}

impl Target {
    /// Resolve the endpoint to connect to based on the deployment type:
    ///
    /// - `AURORA` / `RDS_MULTI_AZ_CLUSTER` → cluster endpoint (+ port)
    /// - `RDS_MULTI_AZ_INSTANCE` → first instance's host (+ port)
    ///
    /// One test body works across all three deployments because only the
    /// endpoint differs.
    pub fn from_env_info(info: &TestEnvironmentInfo) -> Result<Self, BoxError> {
        let db = &info.database_info;
        let (host, port) = match info.request.deployment {
            DatabaseEngineDeployment::Aurora | DatabaseEngineDeployment::RdsMultiAzCluster => {
                let ep = db.cluster_endpoint.as_ref().ok_or(
                    "cluster endpoint required for AURORA/RDS_MULTI_AZ_CLUSTER but is null",
                )?;
                (ep.clone(), db.cluster_endpoint_port)
            }
            DatabaseEngineDeployment::RdsMultiAzInstance => {
                let instance = db.instances.first().ok_or(
                    "RDS_MULTI_AZ_INSTANCE deployment has no instances in TEST_ENV_INFO_JSON",
                )?;
                (instance.host.clone(), instance.port)
            }
            other => {
                return Err(
                    format!("unsupported deployment for connectivity tests: {other:?}").into(),
                );
            }
        };
        Ok(Self {
            host,
            port,
            user: db.username.clone(),
            password: db.password.clone(),
            dbname: db.default_db_name.clone(),
        })
    }

    /// Build a `Target` pointing at the cluster read-only (reader) endpoint.
    ///
    /// Returns an error for deployments without a reader endpoint (the host emits
    /// JSON `null` for `clusterReadOnlyEndpoint` on those). Used by the initial
    /// connection strategy tests that exercise reader-endpoint substitution.
    pub fn from_reader_endpoint(info: &TestEnvironmentInfo) -> Result<Self, BoxError> {
        let db = &info.database_info;
        let host = db
            .cluster_read_only_endpoint
            .as_ref()
            .ok_or("cluster read-only endpoint required but is null")?;
        Ok(Self {
            host: host.clone(),
            port: db.cluster_read_only_endpoint_port,
            user: db.username.clone(),
            password: db.password.clone(),
            dbname: db.default_db_name.clone(),
        })
    }

    /// Build a `Target` pointing at a specific proxied instance (by index into
    /// the proxy database's instance list). Used by the proxied/network-outage
    /// tests, which connect through a Toxiproxy endpoint for one instance.
    pub fn from_proxy_instance(info: &TestEnvironmentInfo, index: usize) -> Result<Self, BoxError> {
        let proxy = info
            .proxy_database_info
            .as_ref()
            .ok_or("proxyDatabaseInfo missing (is NETWORK_OUTAGES_ENABLED set?)")?;
        let db = &proxy.database_info;
        let instance = db
            .instances
            .get(index)
            .ok_or_else(|| format!("proxy instance index {index} out of range"))?;
        Ok(Self {
            host: instance.host.clone(),
            port: instance.port,
            user: db.username.clone(),
            password: db.password.clone(),
            dbname: db.default_db_name.clone(),
        })
    }

    /// Build a `Target` pointing at a specific non-proxied instance (by index
    /// into the real instance list). Used by tests that must reach one named
    /// instance directly rather than the deployment's default endpoint.
    pub fn from_instance(info: &TestEnvironmentInfo, index: usize) -> Result<Self, BoxError> {
        let db = &info.database_info;
        let instance = db
            .instances
            .get(index)
            .ok_or_else(|| format!("instance index {index} out of range"))?;
        Ok(Self {
            host: instance.host.clone(),
            port: instance.port,
            user: db.username.clone(),
            password: db.password.clone(),
            dbname: db.default_db_name.clone(),
        })
    }

    /// Build a `Target` pointing at the proxied cluster read-only (reader)
    /// endpoint.
    pub fn from_proxy_reader(info: &TestEnvironmentInfo) -> Result<Self, BoxError> {
        let proxy = info
            .proxy_database_info
            .as_ref()
            .ok_or("proxyDatabaseInfo missing (is NETWORK_OUTAGES_ENABLED set?)")?;
        let db = &proxy.database_info;
        let host = db
            .cluster_read_only_endpoint
            .as_ref()
            .filter(|ep| !ep.is_empty())
            .ok_or("proxied cluster read-only endpoint missing")?;
        Ok(Self {
            host: host.clone(),
            port: db.cluster_read_only_endpoint_port,
            user: db.username.clone(),
            password: db.password.clone(),
            dbname: db.default_db_name.clone(),
        })
    }

    /// Build a `Target` for the proxied cluster (writer) endpoint, letting the
    /// wrapper resolve topology to the proxied instances. Its DNS indirection
    /// changes the reported host once the wrapper attaches to a concrete
    /// instance, so use an instance endpoint when a test asserts on that host.
    pub fn from_proxy_cluster(info: &TestEnvironmentInfo) -> Result<Self, BoxError> {
        let proxy = info
            .proxy_database_info
            .as_ref()
            .ok_or("proxyDatabaseInfo missing (is NETWORK_OUTAGES_ENABLED set?)")?;
        let db = &proxy.database_info;
        let host = db
            .cluster_endpoint
            .as_ref()
            .filter(|ep| !ep.is_empty())
            .ok_or(
                "proxied cluster endpoint missing (not an Aurora/multi-az-cluster deployment?)",
            )?;
        Ok(Self {
            host: host.clone(),
            port: db.cluster_endpoint_port,
            user: db.username.clone(),
            password: db.password.clone(),
            dbname: db.default_db_name.clone(),
        })
    }
}

// ===== TLS =====

/// Build a rustls `ClientConfig` trusting the RDS CA bundle. Used by the
/// tokio-postgres path (sqlx handles TLS via the connection URL).
///
/// Installs the ring provider first. With the `iam` feature on, `aws-config` pulls
/// `aws-lc-rs` into the graph alongside our `ring`, and rustls then refuses to pick a
/// process-level provider on its own — `ClientConfig::builder()` panics. The driver
/// crates' own examples install a provider for the same reason.
pub fn rustls_config() -> Result<ClientConfig, BoxError> {
    static INSTALL_CRYPTO_PROVIDER: std::sync::Once = std::sync::Once::new();
    INSTALL_CRYPTO_PROVIDER.call_once(|| {
        // Errs only if another provider is already installed, which is equally fine.
        let _ = rustls::crypto::ring::default_provider().install_default();
    });

    let mut root_store = RootCertStore::empty();
    let pem = std::fs::read(RDS_CA_BUNDLE)?;
    let mut reader = BufReader::new(pem.as_slice());
    for cert in rustls_pemfile::certs(&mut reader) {
        let _ = root_store.add(cert?);
    }
    Ok(
        ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(root_store)
            .with_no_client_auth(),
    )
}

/// TLS connector for connections that go through a Toxiproxy endpoint: trusts the
/// RDS CA bundle and verifies the hostname.
///
/// native-tls is used rather than rustls because the handshake needs the hostname
/// substitution [`ProxiedTlsConnector`] performs; use [`rustls_config`] for every
/// non-proxied connection.
pub fn proxied_tls_connector() -> Result<ProxiedTlsConnector, BoxError> {
    let pem = std::fs::read(RDS_CA_BUNDLE)?;
    let mut builder = native_tls::TlsConnector::builder();
    let mut reader = BufReader::new(pem.as_slice());
    for cert in rustls_pemfile::certs(&mut reader) {
        builder.add_root_certificate(native_tls::Certificate::from_der(&cert?)?);
    }
    Ok(ProxiedTlsConnector(builder.build()?))
}

/// Like [`proxied_tls_connector`], but without hostname verification.
///
/// Only for the RDS-Proxy-shaped alias from [`rds_proxy_shaped_target`]: that
/// hostname names an RDS Proxy which does not exist in the test environment, so
/// no certificate can carry it and there is nothing to match the name against.
/// The RDS CA bundle is still trusted, so chain, signature and expiry are all
/// still verified — only the name match is waived, and only here.
pub fn unverified_hostname_tls_connector() -> Result<ProxiedTlsConnector, BoxError> {
    let pem = std::fs::read(RDS_CA_BUNDLE)?;
    let mut builder = native_tls::TlsConnector::builder();
    let mut reader = BufReader::new(pem.as_slice());
    for cert in rustls_pemfile::certs(&mut reader) {
        builder.add_root_certificate(native_tls::Certificate::from_der(&cert?)?);
    }
    builder.danger_accept_invalid_hostnames(true);
    Ok(ProxiedTlsConnector(builder.build()?))
}

/// Verifies the RDS certificate against the host behind a `.proxied` alias.
///
/// The alias resolves to Toxiproxy, which forwards TCP to the real RDS endpoint and
/// terminates no TLS, so the certificate on the wire is the one issued for the
/// un-suffixed host. Verifying against that name keeps hostname checking in force
/// instead of waiving it for a name no certificate can carry.
#[derive(Clone)]
pub struct ProxiedTlsConnector(native_tls::TlsConnector);

impl<S> MakeTlsConnect<S> for ProxiedTlsConnector
where
    S: AsyncRead + AsyncWrite + Unpin + 'static + Send,
{
    type Stream = postgres_native_tls::TlsStream<S>;
    type TlsConnect = postgres_native_tls::TlsConnector;
    type Error = native_tls::Error;

    fn make_tls_connect(&mut self, domain: &str) -> Result<Self::TlsConnect, Self::Error> {
        Ok(postgres_native_tls::TlsConnector::new(
            self.0.clone(),
            certificate_hostname(domain),
        ))
    }
}

/// The hostname the server's certificate is issued for, given the host that was
/// dialed. Only the proxy alias suffix is removed; every other name is verified
/// as-is, so a host that was never proxied cannot have its check weakened.
fn certificate_hostname(dialed: &str) -> &str {
    dialed.strip_suffix(".proxied").unwrap_or(dialed)
}

// ===== Connection-string builders =====

/// libpq key=value connection string for the tokio-postgres wrapper.
/// Connects plain (no wrapper keys — see the module note above); TLS is supplied
/// separately by the caller via `rustls_config()`.
pub fn tokio_conn_str(target: &Target) -> String {
    format!(
        "host={} port={} user={} password={} dbname={} sslmode=require",
        target.host, target.port, target.user, target.password, target.dbname
    )
}

/// `postgres://` URL for the sqlx-postgres wrapper, with plugins disabled via
/// an empty `wrapperPlugins=` (see the module note above).
pub fn sqlx_pg_url(target: &Target) -> String {
    format!(
        "postgres://{}:{}@{}:{}/{}?sslmode=require&wrapperPlugins=",
        target.user, target.password, target.host, target.port, target.dbname
    )
}

/// `mysql://` URL for the sqlx-mysql wrapper, with plugins disabled via an empty
/// `wrapperPlugins=`.
pub fn sqlx_mysql_url(target: &Target) -> String {
    format!(
        "mysql://{}:{}@{}:{}/{}?wrapperPlugins=",
        target.user, target.password, target.host, target.port, target.dbname
    )
}

// ===== IAM authentication =====

/// Quote a libpq `key=value` value the way the tokio-postgres parser expects.
///
/// Mirrors `aws-tokio-postgres`'s private `encode_libpq_value`. Quoting is not
/// optional: a bare empty value swallows the following token, so `password= dbname=d`
/// parses as the password `"dbname=d"` with no database set.
fn encode_libpq_value(value: &str) -> String {
    let needs_quotes = value.is_empty()
        || value
            .chars()
            .any(|c| c.is_whitespace() || c == '\'' || c == '\\');
    if !needs_quotes {
        return value.to_string();
    }
    let escaped = value.replace('\\', "\\\\").replace('\'', "\\'");
    format!("'{escaped}'")
}

#[derive(Debug, Clone)]
pub struct AwsIamProps {
    pub user: String,
    pub password: String,
    pub iam_region: String,
    pub iam_host: Option<String>,
}

impl AwsIamProps {
    pub fn new(info: &TestEnvironmentInfo, user: &str, password: &str) -> Self {
        Self {
            user: user.to_string(),
            password: password.to_string(),
            iam_region: info
                .region
                .clone()
                .expect("region is required when the IAM feature is enabled"),
            iam_host: None,
        }
    }

    /// The wrapper-owned properties every IAM case adds.
    fn wrapper_props(&self) -> Vec<(&'static str, &str)> {
        let mut props = vec![
            ("wrapperPlugins", "iam"),
            ("iamRegion", self.iam_region.as_str()),
        ];
        if let Some(iam_host) = &self.iam_host {
            props.push(("iamHost", iam_host.as_str()));
        }
        props
    }

    /// libpq `key=value` connection string for the tokio-postgres wrapper.
    pub fn tokio_conn_str(&self, target: &Target) -> String {
        let mut parts = vec![
            format!("host={}", encode_libpq_value(&target.host)),
            format!("port={}", target.port),
            format!("user={}", encode_libpq_value(&self.user)),
            format!("password={}", encode_libpq_value(&self.password)),
            format!("dbname={}", encode_libpq_value(&target.dbname)),
            "sslmode=require".to_string(),
        ];
        parts.extend(
            self.wrapper_props()
                .iter()
                .map(|(k, v)| format!("{k}={}", encode_libpq_value(v))),
        );
        parts.join(" ")
    }

    /// `postgres://` URL for the sqlx-postgres wrapper.
    pub fn sqlx_pg_url(&self, target: &Target) -> String {
        format!(
            "postgres://{}:{}@{}:{}/{}?sslmode=require&{}",
            encode_userinfo(&self.user),
            encode_userinfo(&self.password),
            target.host,
            target.port,
            target.dbname,
            self.url_query(),
        )
    }

    /// `mysql://` URL for the sqlx-mysql wrapper. `allowsCleartextPassword` is
    /// required: the IAM token travels in the password field and RDS answers with an
    /// auth switch to `mysql_clear_password`, which sqlx refuses otherwise.
    /// `ssl-mode=required` is explicit because that password is sent in the clear.
    pub fn sqlx_mysql_url(&self, target: &Target) -> String {
        format!(
            "mysql://{}:{}@{}:{}/{}?ssl-mode=required&allowsCleartextPassword=true&{}",
            encode_userinfo(&self.user),
            encode_userinfo(&self.password),
            target.host,
            target.port,
            target.dbname,
            self.url_query(),
        )
    }

    fn url_query(&self) -> String {
        self.wrapper_props()
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&")
    }
}

/// The IAM user the host granted database access to.
pub fn iam_username(info: &TestEnvironmentInfo) -> String {
    info.iam_username
        .clone()
        .expect("iamUsername is required when the IAM feature is enabled")
}

/// Whether the IAM cases apply to this environment: it must carry the `IAM`
/// feature and must not be a performance or blue/green environment. Logs and
/// returns false when it does not qualify.
pub fn iam_enabled(info: &TestEnvironmentInfo) -> bool {
    let guards = [
        require_feature(info, TestEnvironmentFeatures::Iam),
        skip_for_feature(info, TestEnvironmentFeatures::Performance),
        skip_for_feature(info, TestEnvironmentFeatures::BlueGreenDeployment),
    ];
    !guards.into_iter().any(GuardOutcome::skip_logged)
}

/// Resolve a hostname to its first IPv4 address. IPv4 only on purpose: an AAAA
/// answer would fail for reasons unrelated to what these tests assert.
pub fn host_to_ip(hostname: &str) -> String {
    use std::net::ToSocketAddrs;
    (hostname, 0u16)
        .to_socket_addrs()
        .unwrap_or_else(|e| panic!("resolve {hostname}: {e}"))
        .find(|addr| addr.is_ipv4())
        .unwrap_or_else(|| panic!("no IPv4 address for {hostname}"))
        .ip()
        .to_string()
}

/// Render an error with its whole cause chain — the top-level `Display` of the
/// drivers' error enums omits the underlying auth or signing failure.
pub fn describe_error(error: &(dyn std::error::Error + 'static)) -> String {
    let mut out = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        out.push_str(&format!("\n    caused by: {cause}"));
        source = cause.source();
    }
    out
}

/// Assert a failed IAM connection was rejected by the database, not by local
/// configuration. Without this an IAM test passes on any error at all — a missing
/// `iam` cargo feature makes every connection fail with `Unknown plugin code`.
pub fn assert_rejected_by_server(error: &BoxError) {
    let described = describe_error(error.as_ref());
    assert_iam_plugin_present(&described);
    assert!(
        !described.contains("username"),
        "expected a server-side rejection, not a username configuration error: {described}"
    );
}

/// Assert a failed IAM connection was rejected by the plugin's own username guard,
/// before any token was generated.
pub fn assert_rejected_for_missing_username(error: &BoxError) {
    let described = describe_error(error.as_ref());
    assert_iam_plugin_present(&described);
    assert!(
        described.contains("username"),
        "expected the plugin's missing-username error: {described}"
    );
}

fn assert_iam_plugin_present(described: &str) {
    assert!(
        !described.contains("Unknown plugin code"),
        "the IAM plugin is not compiled in — the integration-test crate needs the \
         `iam` cargo feature: {described}"
    );
}

// ===== Wrapper-enabled connection builders =====
//
// The plain builders above force `wrapperPlugins=` (no plugins) so connectivity
// tests exercise pass-through. The builders below enable a chosen plugin chain
// plus optional extra wrapper properties, for tests that exercise plugin
// behavior (e.g. the initial connection strategy plugin).

/// A wrapper plugin chain plus extra wrapper properties to apply to a connection.
#[derive(Debug, Clone, Default)]
pub struct WrapperOpts {
    /// Value for `wrapperPlugins` (e.g. `"initialConnection"`). Empty = no plugins.
    pub plugins: String,
    /// Extra wrapper properties as `(key, value)` pairs (e.g.
    /// `("endpointSubstitutionRole", "none")`).
    pub extra: Vec<(String, String)>,
}

impl WrapperOpts {
    /// Options enabling a single plugin chain with no extra properties.
    pub fn with_plugins(plugins: impl Into<String>) -> Self {
        Self {
            plugins: plugins.into(),
            extra: Vec::new(),
        }
    }

    /// Add a wrapper property, builder-style.
    pub fn prop(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra.push((key.into(), value.into()));
        self
    }

    /// Render as `&`-joined `key=value` query params, always leading with
    /// `wrapperPlugins`. The result never starts with `&`.
    fn query_params(&self) -> String {
        let mut params = format!("wrapperPlugins={}", self.plugins);
        for (k, v) in &self.extra {
            params.push('&');
            params.push_str(k);
            params.push('=');
            params.push_str(v);
        }
        params
    }
}

/// libpq key=value connection string for the tokio-postgres wrapper with a
/// chosen plugin chain and extra wrapper properties. TLS is supplied separately
/// by the caller via `rustls_config()`.
pub fn tokio_conn_str_with_opts(target: &Target, opts: &WrapperOpts) -> String {
    let mut s = format!(
        "host={} port={} user={} password={} dbname={} sslmode=require wrapperPlugins={}",
        target.host, target.port, target.user, target.password, target.dbname, opts.plugins
    );
    for (k, v) in &opts.extra {
        s.push(' ');
        s.push_str(k);
        s.push('=');
        s.push_str(v);
    }
    s
}

/// `postgres://` URL for the sqlx-postgres wrapper with a chosen plugin chain and
/// extra wrapper properties.
pub fn sqlx_pg_url_with_opts(target: &Target, opts: &WrapperOpts) -> String {
    format!(
        "postgres://{}:{}@{}:{}/{}?sslmode=require&{}",
        target.user,
        target.password,
        target.host,
        target.port,
        target.dbname,
        opts.query_params()
    )
}

/// `mysql://` URL for the sqlx-mysql wrapper with a chosen plugin chain and extra
/// wrapper properties.
pub fn sqlx_mysql_url_with_opts(target: &Target, opts: &WrapperOpts) -> String {
    format!(
        "mysql://{}:{}@{}:{}/{}?{}",
        target.user,
        target.password,
        target.host,
        target.port,
        target.dbname,
        opts.query_params()
    )
}

// ===== AWS Secrets Manager authentication =====

/// The `awsSecretsManager` plugin fetches the database credentials from an AWS
/// Secrets Manager secret and injects them as the connection user/password. The
/// tests create the secret in-test (see [`SecretFixture`]) and connect with
/// **no** user/password in the URL, so only the fetched credentials can
/// authenticate.
///
/// The Rust wrapper exposes a single Secrets Manager plugin (stale-while-
/// revalidate behavior) registered under `awsSecretsManager`.
#[derive(Debug, Clone)]
pub struct AwsSecretsManagerProps {
    /// The secret name or ARN (`secretsManagerSecretId`).
    pub secret_id: String,
    /// The region (`secretsManagerRegion`). `None` lets the plugin resolve it
    /// from the secret ARN (or fall back to its own default), exercising the
    /// ARN-region path.
    pub region: Option<String>,
    /// Optional custom Secrets Manager endpoint (`secretsManagerEndpoint`).
    pub endpoint: Option<String>,
    /// Optional JSON key holding the username (`secretsManagerSecretUsernameProperty`).
    pub username_key: Option<String>,
    /// Optional JSON key holding the password (`secretsManagerSecretPasswordProperty`).
    pub password_key: Option<String>,
}

impl AwsSecretsManagerProps {
    /// Build props for a secret id, defaulting the region to the environment's
    /// region. Pass a bare id (region defaults) or an ARN.
    pub fn new(info: &TestEnvironmentInfo, secret_id: &str) -> Self {
        Self {
            secret_id: secret_id.to_string(),
            region: info.region.clone(),
            endpoint: None,
            username_key: None,
            password_key: None,
        }
    }

    /// Build props that omit the region, so the plugin resolves it from the ARN.
    pub fn with_arn(secret_arn: &str) -> Self {
        Self {
            secret_id: secret_arn.to_string(),
            region: None,
            endpoint: None,
            username_key: None,
            password_key: None,
        }
    }

    /// The wrapper-owned properties every Secrets Manager case adds. The plugin
    /// code is `awsSecretsManager`; credentials are injected by the plugin, so no
    /// user/password appears here.
    fn wrapper_props(&self) -> Vec<(&'static str, &str)> {
        let mut props = vec![("wrapperPlugins", "awsSecretsManager")];
        props.push(("secretsManagerSecretId", self.secret_id.as_str()));
        if let Some(region) = &self.region {
            props.push(("secretsManagerRegion", region.as_str()));
        }
        if let Some(endpoint) = &self.endpoint {
            props.push(("secretsManagerEndpoint", endpoint.as_str()));
        }
        if let Some(username_key) = &self.username_key {
            props.push((
                "secretsManagerSecretUsernameProperty",
                username_key.as_str(),
            ));
        }
        if let Some(password_key) = &self.password_key {
            props.push((
                "secretsManagerSecretPasswordProperty",
                password_key.as_str(),
            ));
        }
        props
    }

    fn url_query(&self) -> String {
        self.wrapper_props()
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&")
    }

    /// libpq `key=value` connection string for the tokio-postgres wrapper. No
    /// `user`/`password` keys: the plugin injects them from the fetched secret.
    pub fn tokio_conn_str(&self, target: &Target) -> String {
        let mut parts = vec![
            format!("host={}", encode_libpq_value(&target.host)),
            format!("port={}", target.port),
            format!("dbname={}", encode_libpq_value(&target.dbname)),
            "sslmode=require".to_string(),
        ];
        parts.extend(
            self.wrapper_props()
                .iter()
                .map(|(k, v)| format!("{k}={}", encode_libpq_value(v))),
        );
        parts.join(" ")
    }

    /// `postgres://` URL for the sqlx-postgres wrapper. No userinfo: the plugin
    /// injects the fetched credentials before the terminal plugin builds the
    /// driver URL.
    pub fn sqlx_pg_url(&self, target: &Target) -> String {
        format!(
            "postgres://{}:{}/{}?sslmode=require&{}",
            target.host,
            target.port,
            target.dbname,
            self.url_query(),
        )
    }

    /// `mysql://` URL for the sqlx-mysql wrapper. No userinfo (the plugin injects
    /// the fetched credentials) and no `allowsCleartextPassword`: unlike IAM,
    /// Secrets Manager supplies a real password, so this authenticates normally.
    /// `ssl-mode=required` keeps the credential exchange encrypted.
    pub fn sqlx_mysql_url(&self, target: &Target) -> String {
        format!(
            "mysql://{}:{}/{}?ssl-mode=required&{}",
            target.host,
            target.port,
            target.dbname,
            self.url_query(),
        )
    }
}

/// Whether the Secrets Manager tests apply to this environment.
///
/// IAM is required alongside SECRETS_MANAGER because IAM is only enabled for
/// real RDS/Aurora environments, never Docker, which is what guarantees valid
/// AWS credentials for the `CreateSecret`/`GetSecretValue`/`DeleteSecret` calls
/// these tests make. Logs and returns false when it does not apply.
pub fn secrets_manager_enabled(info: &TestEnvironmentInfo) -> bool {
    let guards = [
        require_feature(info, TestEnvironmentFeatures::SecretsManager),
        require_feature(info, TestEnvironmentFeatures::Iam),
        skip_for_feature(info, TestEnvironmentFeatures::Performance),
        skip_for_feature(info, TestEnvironmentFeatures::BlueGreenDeployment),
    ];
    for guard in guards {
        if let GuardOutcome::Skip(reason) = guard {
            eprintln!("[skip] {reason}");
            return false;
        }
    }
    true
}

/// The region to provision the test secret in: the environment's region, or
/// `us-east-1` as a last resort (matching the plugin's default). The JDBC suite
/// falls back to `us-east-2`; the environment always carries a region when the
/// SECRETS_MANAGER+IAM features are present, so the fallback is only defensive.
pub fn secrets_manager_region(info: &TestEnvironmentInfo) -> String {
    info.region
        .clone()
        .unwrap_or_else(|| "us-east-1".to_string())
}

/// Assert a failed Secrets Manager connection was not caused by the plugin being
/// absent (i.e. the `aws-secrets-manager` cargo feature is missing). Without this
/// a test could pass on `Unknown plugin code` — the same trap the IAM asserts guard.
pub fn assert_secrets_manager_plugin_present(error: &BoxError) {
    let described = describe_error(error.as_ref());
    assert!(
        !described.contains("Unknown plugin code"),
        "the Secrets Manager plugin is not compiled in — the integration-test crate \
         needs the `aws-secrets-manager` cargo feature: {described}"
    );
}

/// A Secrets Manager secret provisioned for the lifetime of a test.
///
/// [`create`](SecretFixture::create) writes a secret holding the given
/// credentials as JSON; [`delete`](SecretFixture::delete) removes it. Teardown is
/// an explicit `delete().await` (Rust `Drop` cannot be async), so each test calls
/// it before asserting. The secret name is unique per run
/// (`aws-rust-wrapper-it-sm-<uuid>`) so a leaked secret from a panicking test is
/// self-identifying and cheap to sweep. Credentials for the SDK calls come from
/// the default AWS credential chain.
pub struct SecretFixture {
    client: aws_sdk_secretsmanager::Client,
    secret_id: String,
    arn: String,
}

impl SecretFixture {
    /// Create a secret whose JSON body is exactly `json_body`. Use this to
    /// provision secrets with custom key names or malformed payloads.
    pub async fn create_with_body(region: &str, json_body: &str) -> Result<Self, BoxError> {
        let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new(region.to_string()))
            .load()
            .await;
        let client = aws_sdk_secretsmanager::Client::new(&config);

        let secret_id = format!("aws-rust-wrapper-it-sm-{}", uuid::Uuid::new_v4());
        let response = client
            .create_secret()
            .name(&secret_id)
            .secret_string(json_body)
            .send()
            .await?;
        let arn = response
            .arn()
            .ok_or("CreateSecret response did not contain an ARN")?
            .to_string();

        Ok(Self {
            client,
            secret_id,
            arn,
        })
    }

    /// Create a secret holding standard `{"username":..,"password":..}` credentials.
    pub async fn create(region: &str, username: &str, password: &str) -> Result<Self, BoxError> {
        let body = serde_json::json!({ "username": username, "password": password }).to_string();
        Self::create_with_body(region, &body).await
    }

    /// The secret's name (usable as `secretsManagerSecretId`).
    pub fn secret_id(&self) -> &str {
        &self.secret_id
    }

    /// The secret's ARN (usable as `secretsManagerSecretId`; the region is
    /// parsed from it when no explicit region is supplied).
    pub fn arn(&self) -> &str {
        &self.arn
    }

    /// Delete the secret. Call this at the end of each test (explicit async
    /// teardown, since `Drop` cannot be async). Uses force-delete-without-recovery
    /// so the name is immediately reusable and no recovery window lingers.
    pub async fn delete(self) {
        if let Err(e) = self
            .client
            .delete_secret()
            .secret_id(&self.secret_id)
            .force_delete_without_recovery(true)
            .send()
            .await
        {
            // A failed cleanup must not mask the test result; log and move on.
            eprintln!("[warn] failed to delete test secret: {e}");
        }
    }
}

// ===== Instance-id SQL (connectivity assertion) =====

/// SQL that returns the identifier of the instance the connection landed on.
/// Running this proves a real database node was reached (stronger than
/// `SELECT 1`).
///
/// Returns `None` for unsupported (deployment, engine) combinations.
pub fn instance_id_sql(
    engine: DatabaseEngine,
    deployment: DatabaseEngineDeployment,
) -> Option<&'static str> {
    use DatabaseEngine::*;
    use DatabaseEngineDeployment::*;
    match (deployment, engine) {
        (Aurora, Pg) => Some("SELECT pg_catalog.aurora_db_instance_identifier()"),
        (Aurora, Mysql) => Some("SELECT @@aurora_server_id as id"),
        (RdsMultiAzCluster, Pg) => Some(
            "SELECT SUBSTRING(endpoint FROM 0 FOR POSITION('.' IN endpoint)) as id \
             FROM rds_tools.show_topology() \
             WHERE id IN (SELECT dbi_resource_id FROM rds_tools.dbi_resource_id())",
        ),
        (RdsMultiAzCluster, Mysql) => Some(
            "SELECT SUBSTRING_INDEX(endpoint, '.', 1) as id \
             FROM mysql.rds_topology WHERE id=@@server_id",
        ),
        // RDS_MULTI_AZ_INSTANCE has a single instance, so asking which one the
        // connection landed on proves nothing. Callers fall back to a plain
        // connectivity check.
        _ => None,
    }
}

// ===== Feature guards (skip/require) =====

/// Outcome of a feature guard: either proceed, or skip with a reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuardOutcome {
    Proceed,
    Skip(String),
}

impl GuardOutcome {
    /// Log the skip reason, if any, and report whether the test should stop.
    /// The one place a `[skip]` line is emitted: every test file consumes a
    /// guard this way, so the reason always comes from the guard itself rather
    /// than being retyped at the call site.
    ///
    /// Writes to stderr rather than `log`, because this crate cannot assume the
    /// test binary installed a logger — a `log::info!` here is dropped whenever
    /// `init_logging` has not run.
    #[must_use]
    pub fn skip_logged(self) -> bool {
        match self {
            GuardOutcome::Proceed => false,
            GuardOutcome::Skip(reason) => {
                eprintln!("[skip] {reason}");
                true
            }
        }
    }
}

/// Require a feature to be present; returns `Skip` (with a reason) if absent.
pub fn require_feature(
    info: &TestEnvironmentInfo,
    feature: TestEnvironmentFeatures,
) -> GuardOutcome {
    if info.has_feature(feature) {
        GuardOutcome::Proceed
    } else {
        GuardOutcome::Skip(format!("required feature {feature:?} not enabled"))
    }
}

/// Require the environment to run a given engine; returns `Skip` (with a reason)
/// otherwise. For tests that are engine-specific but not driver-specific.
pub fn require_engine(info: &TestEnvironmentInfo, engine: DatabaseEngine) -> GuardOutcome {
    if info.request.engine == engine {
        GuardOutcome::Proceed
    } else {
        GuardOutcome::Skip(format!(
            "test requires engine {engine:?}, got {:?}",
            info.request.engine
        ))
    }
}

/// Skip if a feature is present; returns `Skip` (with a reason) when it is.
pub fn skip_for_feature(
    info: &TestEnvironmentInfo,
    feature: TestEnvironmentFeatures,
) -> GuardOutcome {
    if info.has_feature(feature) {
        GuardOutcome::Skip(format!("feature {feature:?} is enabled; skipping"))
    } else {
        GuardOutcome::Proceed
    }
}

/// Require one of the given deployment types.
pub fn require_deployment_any(
    info: &TestEnvironmentInfo,
    deployments: &[DatabaseEngineDeployment],
) -> GuardOutcome {
    if deployments.contains(&info.request.deployment) {
        GuardOutcome::Proceed
    } else {
        GuardOutcome::Skip(format!(
            "deployment {:?} not in {:?}",
            info.request.deployment, deployments
        ))
    }
}

// ===== Driver selection =====

/// Which wrapper driver crate a test exercises. Which drivers are in play for a
/// given cell is decided by the host and delivered in `TEST_ENV_INFO_JSON` as
/// `SKIP_*_DRIVER_TESTS` features.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TestDriver {
    TokioPostgres,
    SqlxPostgres,
    SqlxMysql,
}

impl TestDriver {
    /// Every driver the wrapper ships.
    pub const ALL: [TestDriver; 3] = [
        TestDriver::TokioPostgres,
        TestDriver::SqlxPostgres,
        TestDriver::SqlxMysql,
    ];

    /// Returns the database engine this driver supports.
    pub fn engine(self) -> DatabaseEngine {
        match self {
            Self::TokioPostgres | Self::SqlxPostgres => DatabaseEngine::Pg,
            Self::SqlxMysql => DatabaseEngine::Mysql,
        }
    }

    /// The feature the host emits to disable this driver for a cell.
    pub fn skip_feature(self) -> TestEnvironmentFeatures {
        match self {
            Self::TokioPostgres => TestEnvironmentFeatures::SkipTokioPostgresDriverTests,
            Self::SqlxPostgres => TestEnvironmentFeatures::SkipSqlxPostgresDriverTests,
            Self::SqlxMysql => TestEnvironmentFeatures::SkipSqlxMysqlDriverTests,
        }
    }
}

/// The drivers this environment allows: compatible with the provisioned engine and
/// not disabled by a `SKIP_*_DRIVER_TESTS` feature.
pub fn allowed_drivers(info: &TestEnvironmentInfo) -> Vec<TestDriver> {
    TestDriver::ALL
        .into_iter()
        .filter(|driver| {
            driver.engine() == info.request.engine && !info.has_feature(driver.skip_feature())
        })
        .collect()
}

/// Require a specific driver; returns `Skip` (with a reason) if the environment's
/// engine is incompatible or the host disabled that driver.
pub fn require_driver(info: &TestEnvironmentInfo, driver: TestDriver) -> GuardOutcome {
    if driver.engine() != info.request.engine {
        GuardOutcome::Skip(format!(
            "driver {:?} requires engine {:?}, got {:?}",
            driver,
            driver.engine(),
            info.request.engine
        ))
    } else if info.has_feature(driver.skip_feature()) {
        GuardOutcome::Skip(format!(
            "driver {driver:?} is disabled for this environment"
        ))
    } else {
        GuardOutcome::Proceed
    }
}

/// Build a connection URL with B/G plugins for the given driver + target.
///
/// Both Postgres drivers take the `postgres://` URL form rather than a libpq
/// key=value string, because the wrapper only parses `wrapperPlugins` out of URL
/// query parameters.
pub fn bg_conn_str(driver: TestDriver, target: &Target) -> String {
    match driver {
        TestDriver::TokioPostgres | TestDriver::SqlxPostgres => format!(
            "postgres://{}:{}@{}:{}/{}?sslmode=require&wrapperPlugins=initialConnection,failover,bg",
            target.user, target.password, target.host, target.port, target.dbname
        ),
        TestDriver::SqlxMysql => format!(
            "mysql://{}:{}@{}:{}/{}?wrapperPlugins=initialConnection,failover,bg",
            target.user, target.password, target.host, target.port, target.dbname
        ),
    }
}

// ===== Failover test helpers =====

/// Build the `clusterInstanceHostPattern` for the proxied topology:
/// `?.<proxied-instance-suffix>:<proxied-instance-port>`. The `?` placeholder is
/// where the wrapper substitutes each instance id read from the topology table,
/// so discovered hosts resolve to the Toxiproxy endpoints rather than the real
/// instances. Reads the proxied database info (requires `NETWORK_OUTAGES_ENABLED`).
pub fn proxied_host_pattern(info: &TestEnvironmentInfo) -> Result<String, BoxError> {
    let proxy = info
        .proxy_database_info
        .as_ref()
        .ok_or("proxyDatabaseInfo missing (is NETWORK_OUTAGES_ENABLED set?)")?;
    let db = &proxy.database_info;
    let suffix = db
        .instance_endpoint_suffix
        .as_ref()
        .filter(|s| !s.is_empty())
        .ok_or("proxied instanceEndpointSuffix missing")?;
    Ok(format!("?.{}:{}", suffix, db.instance_endpoint_port))
}

/// Percent-encode the reserved characters (`?` and `:`) that appear in a
/// `clusterInstanceHostPattern` value so it survives URL query parsing. The
/// wrapper percent-decodes query values, recovering the original pattern.
fn encode_query_value(value: &str) -> String {
    value.replace('?', "%3F").replace(':', "%3A")
}

/// Connection URL for a failover test: the `failover` plugin, a proxied
/// `clusterInstanceHostPattern`, and any `extra` wrapper properties appended as
/// query parameters.
///
/// Both Postgres drivers take the `postgres://` form, since the wrapper parses
/// `wrapperPlugins` only from URL query parameters.
pub fn failover_conn_str(
    driver: TestDriver,
    target: &Target,
    host_pattern: &str,
    extra: &[(&str, &str)],
) -> String {
    // tokio-postgres takes the libpq key=value form. Using it here is deliberate:
    // that parser REJECTS an unrecognized key, so a wrapper property missing from
    // `ALL_WRAPPER_PROPERTIES` fails the connection instead of being silently
    // dropped the way the sqlx URL path drops it.
    if driver == TestDriver::TokioPostgres {
        let mut parts = vec![
            format!("host={}", encode_libpq_value(&target.host)),
            format!("port={}", target.port),
            format!("user={}", encode_libpq_value(&target.user)),
            format!("password={}", encode_libpq_value(&target.password)),
            format!("dbname={}", encode_libpq_value(&target.dbname)),
            "sslmode=require".to_string(),
            "wrapperPlugins=failover".to_string(),
            format!(
                "clusterInstanceHostPattern={}",
                encode_libpq_value(host_pattern)
            ),
        ];
        for (k, v) in extra {
            parts.push(format!("{k}={}", encode_libpq_value(v)));
        }
        return parts.join(" ");
    }

    let mut query = format!(
        "wrapperPlugins=failover&clusterInstanceHostPattern={}",
        encode_query_value(host_pattern)
    );
    for (k, v) in extra {
        query.push('&');
        query.push_str(k);
        query.push('=');
        query.push_str(&encode_query_value(v));
    }
    match driver {
        TestDriver::SqlxPostgres => format!(
            "postgres://{}:{}@{}:{}/{}?sslmode=require&{}",
            target.user, target.password, target.host, target.port, target.dbname, query
        ),
        TestDriver::SqlxMysql => format!(
            "mysql://{}:{}@{}:{}/{}?{}",
            target.user, target.password, target.host, target.port, target.dbname, query
        ),
        TestDriver::TokioPostgres => unreachable!("handled above"),
    }
}

/// Build a `Target` whose hostname is shaped like an RDS Proxy endpoint but
/// resolves, via a Docker network alias, to the Toxiproxy fronting the first
/// instance.
///
/// The wrapper decides whether an endpoint is an RDS Proxy purely by hostname
/// regex (`rds_utils::is_rds_proxy_dns`), so no RDS Proxy resource is needed to
/// exercise the "failover disabled for RDS Proxy" path. The prefix here must
/// match `RDS_PROXY_SHAPED_ALIAS_PREFIX` in the Java host, which registers the
/// alias.
pub fn rds_proxy_shaped_target(info: &TestEnvironmentInfo) -> Result<Target, BoxError> {
    let db = &info.database_info;
    let suffix = db
        .instance_endpoint_suffix
        .as_ref()
        .filter(|s| !s.is_empty())
        .ok_or("instanceEndpointSuffix missing; cannot build an RDS-Proxy-shaped host")?;
    let proxy = info
        .proxy_database_info
        .as_ref()
        .ok_or("proxyDatabaseInfo missing (is NETWORK_OUTAGES_ENABLED set?)")?;
    Ok(Target {
        host: format!("test-proxy.proxy-{suffix}"),
        // The alias points at the per-instance Toxiproxy, which listens on the
        // shared proxy port.
        port: proxy.database_info.instance_endpoint_port,
        user: db.username.clone(),
        password: db.password.clone(),
        dbname: db.default_db_name.clone(),
    })
}

/// Strip the `.proxied` suffix before RDS classification, so proxied hostnames
/// are still recognized as RDS/Aurora endpoints.
///
/// Writes a single process-global slot, so it suits a dedicated test binary
/// rather than one mixed with tests asserting on un-stripped hosts.
pub fn install_proxied_host_hook() {
    aws_advanced_rust_driver_wrapper_core::rds_utils::set_prepare_host_func(|host| {
        host.strip_suffix(".proxied").map(str::to_string)
    });
}

/// Which failover outcome the wrapper reported.
///
/// The plugin signals an outcome by returning a `FailoverError`, so a test
/// asserts on the kind of error it got back rather than on a success value.
/// `FailoverError` carries no host, so there is nothing else to inspect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailoverKind {
    /// Failover succeeded; the original operation should be retried.
    Success,
    /// Failover succeeded inside a transaction; the transaction outcome is
    /// unknown and must be retried from the beginning.
    TransactionStateUnknown,
    /// Failover failed; the connection is dead.
    Failed,
    /// Not a failover signal — the connection simply died, or the error came
    /// from somewhere else entirely.
    NotFailover,
}

/// Map a typed [`FailoverError`] to its kind.
fn failover_error_kind(
    err: &aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError,
) -> FailoverKind {
    use aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError;
    match err {
        FailoverError::Success { .. } => FailoverKind::Success,
        FailoverError::TransactionStateUnknown { .. } => FailoverKind::TransactionStateUnknown,
        FailoverError::Failed { .. } => FailoverKind::Failed,
        _ => panic!("unrecognized failover outcome, FailoverKind needs a new kind: {err}"),
    }
}

/// Classify a `PluginError`, which is what the tokio-postgres path returns
/// directly from its public API.
pub fn classify_plugin_error(
    err: &aws_advanced_rust_driver_wrapper_core::PluginError,
) -> FailoverKind {
    use aws_advanced_rust_driver_wrapper_core::PluginError;
    match err {
        PluginError::Failover(fo) => failover_error_kind(fo),
        _ => FailoverKind::NotFailover,
    }
}

/// Classify a `sqlx::Error` from either sqlx path.
///
/// Prefers downcasting the `FailoverError` out of the error's `#[source]`, the
/// same recovery the driver crates expose to users. Falls back to matching the
/// rendered message because only the Postgres boundary preserves the type today
/// — MySQL still flattens to `Error::Protocol(<display>)`. Drop the fallback
/// once both preserve it.
pub fn classify_sqlx_error(err: &sqlx::Error) -> FailoverKind {
    use aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError;

    if let Some(fo) = std::error::Error::source(err).and_then(|s| s.downcast_ref::<FailoverError>())
    {
        return failover_error_kind(fo);
    }

    let msg = err.to_string();
    if msg.contains("transaction outcome is unknown") {
        // Checked before the "failover succeeded" arm: this rendering contains
        // that phrase too, so order decides the answer.
        FailoverKind::TransactionStateUnknown
    } else if msg.contains("failover succeeded") {
        FailoverKind::Success
    } else if msg.contains("failover failed") {
        FailoverKind::Failed
    } else {
        FailoverKind::NotFailover
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A representative Aurora-PG payload matching the Java host's JSON shape.
    fn aurora_pg_json() -> &'static str {
        r#"{
            "request": {
                "engine": "PG",
                "deployment": "AURORA",
                "features": ["AWS_CREDENTIALS_ENABLED", "NETWORK_OUTAGES_ENABLED"],
                "numOfInstances": 1
            },
            "databaseInfo": {
                "username": "test_user",
                "password": "secret",
                "defaultDbName": "test_db",
                "clusterEndpoint": "cluster.cluster-xyz.us-east-2.rds.amazonaws.com",
                "clusterEndpointPort": 5432,
                "clusterReadOnlyEndpoint": "cluster.cluster-ro-xyz.us-east-2.rds.amazonaws.com",
                "clusterReadOnlyEndpointPort": 5432,
                "instanceEndpointSuffix": "xyz.us-east-2.rds.amazonaws.com",
                "instanceEndpointPort": 5432,
                "instances": [
                    {"instanceId": "instance-1", "host": "instance-1.xyz.us-east-2.rds.amazonaws.com", "port": 5432}
                ]
            },
            "proxyDatabaseInfo": {
                "username": "test_user",
                "password": "secret",
                "defaultDbName": "test_db",
                "clusterEndpoint": "cluster.cluster-xyz.us-east-2.rds.amazonaws.com",
                "clusterEndpointPort": 5432,
                "instanceEndpointSuffix": "xyz.us-east-2.rds.amazonaws.com.proxied",
                "instanceEndpointPort": 8666,
                "instances": [
                    {"instanceId": "instance-1", "host": "instance-1.xyz.us-east-2.rds.amazonaws.com", "port": 8000}
                ],
                "controlPort": 8474
            },
            "awsAccessKeyId": "ignored-unknown-field",
            "region": "us-east-2",
            "iamUsername": "jane_doe"
        }"#
    }

    #[test]
    fn deserializes_host_json_contract() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_pg_json()).unwrap();
        assert_eq!(info.request.engine, DatabaseEngine::Pg);
        assert_eq!(info.request.deployment, DatabaseEngineDeployment::Aurora);
        assert_eq!(info.request.num_of_instances, 1);
        assert!(info.has_feature(TestEnvironmentFeatures::NetworkOutagesEnabled));
        assert_eq!(info.region.as_deref(), Some("us-east-2"));
        assert_eq!(info.iam_username.as_deref(), Some("jane_doe"));
        assert_eq!(info.database_info.username, "test_user");
        assert_eq!(
            info.database_info.cluster_endpoint.as_deref(),
            Some("cluster.cluster-xyz.us-east-2.rds.amazonaws.com")
        );
        assert_eq!(info.database_info.cluster_endpoint_port, 5432);
        assert_eq!(info.database_info.instances.len(), 1);
        assert_eq!(info.database_info.instances[0].instance_id, "instance-1");
    }

    /// Multi-AZ instance payload: `clusterEndpoint` and `clusterReadOnlyEndpoint`
    /// are explicitly `null` (the host never sets them for this deployment).
    /// Verifies the `Option<String>` fields deserialize correctly.
    fn multi_az_instance_json() -> &'static str {
        r#"{
            "request": {
                "engine": "PG",
                "deployment": "RDS_MULTI_AZ_INSTANCE",
                "features": ["NETWORK_OUTAGES_ENABLED"],
                "numOfInstances": 1
            },
            "databaseInfo": {
                "username": "admin",
                "password": "secret",
                "defaultDbName": "test",
                "clusterEndpoint": null,
                "clusterEndpointPort": 0,
                "clusterReadOnlyEndpoint": null,
                "clusterReadOnlyEndpointPort": 0,
                "instanceEndpointSuffix": "xyz.us-east-2.rds.amazonaws.com",
                "instanceEndpointPort": 5432,
                "instances": [
                    {"instanceId": "rds-instance-1", "host": "rds-instance-1.xyz.us-east-2.rds.amazonaws.com", "port": 5432}
                ]
            }
        }"#
    }

    #[test]
    fn deserializes_multi_az_instance_with_null_cluster_endpoint() {
        let info: TestEnvironmentInfo = serde_json::from_str(multi_az_instance_json()).unwrap();
        assert_eq!(
            info.request.deployment,
            DatabaseEngineDeployment::RdsMultiAzInstance
        );
        assert_eq!(info.database_info.cluster_endpoint, None);
        assert_eq!(info.database_info.cluster_read_only_endpoint, None);
        assert_eq!(info.region, None);
        assert_eq!(info.iam_username, None);
        assert_eq!(info.database_info.cluster_endpoint_port, 0);
        assert_eq!(info.database_info.instances.len(), 1);
        assert_eq!(
            info.database_info.instances[0].instance_id,
            "rds-instance-1"
        );
    }

    /// The host serializes with a bare `ObjectMapper` (inclusion `ALWAYS`), so a
    /// field it never set arrives as an explicit `null`, not as an absent key.
    /// `#[serde(default)]` only covers the absent case, so the `null` shape needs
    /// its own coverage.
    #[test]
    fn deserializes_explicit_nulls_for_region_and_iam_username() {
        let json = r#"{
            "request": {"engine": "PG", "deployment": "AURORA", "features": [], "numOfInstances": 1},
            "region": null,
            "iamUsername": null,
            "databaseInfo": {
                "username": "test_user",
                "password": "secret",
                "defaultDbName": "test_db",
                "clusterEndpoint": "c.rds.amazonaws.com",
                "clusterEndpointPort": 5432,
                "instances": []
            }
        }"#;
        let info: TestEnvironmentInfo = serde_json::from_str(json).unwrap();
        assert_eq!(info.region, None);
        assert_eq!(info.iam_username, None);
    }

    #[test]
    fn resolves_multi_az_instance_target_from_instances() {
        let info: TestEnvironmentInfo = serde_json::from_str(multi_az_instance_json()).unwrap();
        let target = Target::from_env_info(&info).unwrap();
        assert_eq!(
            target.host,
            "rds-instance-1.xyz.us-east-2.rds.amazonaws.com"
        );
        assert_eq!(target.port, 5432);
    }

    #[test]
    fn rejects_missing_required_field() {
        // Missing `username` — a truly required field — must fail to parse.
        let json = r#"{
            "request": {"engine": "PG", "deployment": "AURORA", "features": [], "numOfInstances": 1},
            "databaseInfo": {
                "password": "secret",
                "defaultDbName": "test",
                "clusterEndpoint": "c.rds.amazonaws.com",
                "clusterEndpointPort": 5432,
                "instances": []
            }
        }"#;
        assert!(serde_json::from_str::<TestEnvironmentInfo>(json).is_err());
    }

    #[test]
    fn proxy_info_flattens_base_fields_plus_control_port() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_pg_json()).unwrap();
        let proxy = info.proxy_database_info.as_ref().unwrap();
        assert_eq!(proxy.control_port, 8474);
        // Flattened base fields are reachable and the proxy port (8000) differs
        // from the direct port (5432).
        assert_eq!(proxy.database_info.instances[0].port, 8000);
        assert_eq!(proxy.database_info.username, "test_user");
    }

    #[test]
    fn resolves_aurora_endpoint_to_cluster() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_pg_json()).unwrap();
        let target = Target::from_env_info(&info).unwrap();
        assert_eq!(
            target.host,
            "cluster.cluster-xyz.us-east-2.rds.amazonaws.com"
        );
        assert_eq!(target.port, 5432);
        assert_eq!(target.dbname, "test_db");
    }

    #[test]
    fn resolves_proxy_instance_target() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_pg_json()).unwrap();
        let target = Target::from_proxy_instance(&info, 0).unwrap();
        assert_eq!(target.host, "instance-1.xyz.us-east-2.rds.amazonaws.com");
        assert_eq!(target.port, 8000);
    }

    #[test]
    fn conn_string_builders_apply_plugins_policy() {
        let target = Target {
            host: "h".into(),
            port: 5432,
            user: "u".into(),
            password: "p".into(),
            dbname: "d".into(),
        };
        // sqlx disables plugins via the wrapper's own key `wrapperPlugins=`
        // (empty = no plugins).
        assert!(sqlx_pg_url(&target).contains("wrapperPlugins="));
        assert!(!sqlx_pg_url(&target).contains("plugins=none"));
        assert!(sqlx_mysql_url(&target).contains("wrapperPlugins="));
        assert!(!tokio_conn_str(&target).contains("wrapperPlugins"));
        assert!(tokio_conn_str(&target).contains("sslmode=require"));
    }

    fn iam_target() -> Target {
        Target {
            host: "instance-1.xyz.us-east-2.rds.amazonaws.com".into(),
            port: 5432,
            user: "test_user".into(),
            password: "secret".into(),
            dbname: "test_db".into(),
        }
    }

    fn iam_props(password: &str) -> AwsIamProps {
        AwsIamProps {
            user: "jane_doe".into(),
            password: password.into(),
            iam_region: "us-east-2".into(),
            iam_host: None,
        }
    }

    /// The libpq scanner skips whitespace after `=` and reads to the next whitespace,
    /// so an unquoted empty value consumes the key that follows it: `password= dbname=d`
    /// yields the password `"dbname=d"` and no database at all. Both empty-value cases
    /// the IAM suite exercises must therefore be quoted.
    #[test]
    fn tokio_iam_conn_str_quotes_empty_values() {
        let conn_str = iam_props("").tokio_conn_str(&iam_target());
        assert!(conn_str.contains("password=''"), "{conn_str}");
        assert!(conn_str.contains("dbname=test_db"), "{conn_str}");

        let no_user = AwsIamProps {
            user: String::new(),
            ..iam_props("secret")
        };
        let conn_str = no_user.tokio_conn_str(&iam_target());
        assert!(conn_str.contains("user=''"), "{conn_str}");
        assert!(conn_str.contains("password=secret"), "{conn_str}");
    }

    #[test]
    fn iam_conn_strings_carry_the_plugin_and_region() {
        let target = iam_target();
        let props = iam_props("anypassword");
        for conn_str in [
            props.tokio_conn_str(&target),
            props.sqlx_pg_url(&target),
            props.sqlx_mysql_url(&target),
        ] {
            assert!(conn_str.contains("wrapperPlugins=iam"), "{conn_str}");
            assert!(conn_str.contains("iamRegion=us-east-2"), "{conn_str}");
            assert!(!conn_str.contains("iamHost"), "{conn_str}");
        }
        // The MySQL path needs both, or the token is refused or sent unencrypted.
        assert!(
            props
                .sqlx_mysql_url(&target)
                .contains("allowsCleartextPassword=true")
        );
        assert!(props.sqlx_mysql_url(&target).contains("ssl-mode=required"));
    }

    /// The IP-address case connects to an address while the token must be signed for
    /// the hostname, so `iamHost` has to reach every driver's string.
    #[test]
    fn iam_host_override_is_rendered_for_every_driver() {
        let mut props = iam_props("anypassword");
        props.iam_host = Some("instance-1.xyz.us-east-2.rds.amazonaws.com".into());
        let target = Target {
            host: "10.0.0.1".into(),
            ..iam_target()
        };

        assert!(
            props
                .tokio_conn_str(&target)
                .contains("iamHost=instance-1.xyz.us-east-2.rds.amazonaws.com")
        );
        assert!(
            props
                .sqlx_pg_url(&target)
                .contains("iamHost=instance-1.xyz.us-east-2.rds.amazonaws.com")
        );
        assert!(
            props
                .sqlx_mysql_url(&target)
                .contains("iamHost=instance-1.xyz.us-east-2.rds.amazonaws.com")
        );
    }

    /// An IAM token is a presigned URL, and the harness stores passwords raw, so the
    /// URL builders must escape what would otherwise terminate the userinfo component.
    #[test]
    fn iam_urls_escape_the_userinfo() {
        let props = AwsIamProps {
            user: "jane_doe".into(),
            password: "tok/en?a=b&c=d".into(),
            iam_region: "us-east-2".into(),
            iam_host: None,
        };
        let url = props.sqlx_pg_url(&iam_target());
        assert!(!url.contains("tok/en"), "{url}");
        assert!(url.contains("%2F"), "{url}");
        // One `@` only: an unescaped `/` or `?` in the password would otherwise end
        // the authority and split the URL somewhere else entirely.
        assert_eq!(url.matches('@').count(), 1, "{url}");
    }

    #[test]
    fn with_opts_builders_enable_plugins_and_extra_props() {
        let target = Target {
            host: "h".into(),
            port: 5432,
            user: "u".into(),
            password: "p".into(),
            dbname: "d".into(),
        };
        let opts = WrapperOpts::with_plugins("initialConnection")
            .prop("endpointSubstitutionRole", "none")
            .prop("initialConnectionHostSelectorStrategy", "roundRobin");

        let pg = sqlx_pg_url_with_opts(&target, &opts);
        assert!(pg.contains("wrapperPlugins=initialConnection"));
        assert!(pg.contains("endpointSubstitutionRole=none"));
        assert!(pg.contains("initialConnectionHostSelectorStrategy=roundRobin"));
        assert!(pg.contains("sslmode=require"));

        let mysql = sqlx_mysql_url_with_opts(&target, &opts);
        assert!(mysql.contains("wrapperPlugins=initialConnection"));
        assert!(mysql.contains("endpointSubstitutionRole=none"));

        let tokio = tokio_conn_str_with_opts(&target, &opts);
        assert!(tokio.contains("wrapperPlugins=initialConnection"));
        assert!(tokio.contains("endpointSubstitutionRole=none"));
        assert!(tokio.contains("sslmode=require"));
        // Space-separated (libpq), not &-separated.
        assert!(!tokio.contains('&'));
    }

    #[test]
    fn with_plugins_only_has_no_stray_separator() {
        let target = Target {
            host: "h".into(),
            port: 5432,
            user: "u".into(),
            password: "p".into(),
            dbname: "d".into(),
        };
        let opts = WrapperOpts::with_plugins("initialConnection");
        // No extra props -> query ends right after the plugins value.
        assert!(
            sqlx_pg_url_with_opts(&target, &opts).ends_with("wrapperPlugins=initialConnection")
        );
    }

    #[test]
    fn resolves_reader_endpoint_target() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_pg_json()).unwrap();
        let target = Target::from_reader_endpoint(&info).unwrap();
        assert_eq!(
            target.host,
            "cluster.cluster-ro-xyz.us-east-2.rds.amazonaws.com"
        );
        assert_eq!(target.port, 5432);
    }

    #[test]
    fn reader_endpoint_absent_is_an_error() {
        let info: TestEnvironmentInfo = serde_json::from_str(multi_az_instance_json()).unwrap();
        assert!(Target::from_reader_endpoint(&info).is_err());
    }

    #[test]
    fn instance_id_sql_covers_expected_matrix() {
        use DatabaseEngine::*;
        use DatabaseEngineDeployment::*;
        assert!(
            instance_id_sql(Pg, Aurora)
                .unwrap()
                .contains("aurora_db_instance_identifier")
        );
        assert!(
            instance_id_sql(Mysql, Aurora)
                .unwrap()
                .contains("aurora_server_id")
        );
        assert!(instance_id_sql(Pg, RdsMultiAzInstance).is_none());
    }

    #[test]
    fn feature_guards_behave() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_pg_json()).unwrap();
        assert_eq!(
            require_feature(&info, TestEnvironmentFeatures::NetworkOutagesEnabled),
            GuardOutcome::Proceed
        );
        assert!(require_feature(&info, TestEnvironmentFeatures::Iam).skip_logged());
        assert!(
            skip_for_feature(&info, TestEnvironmentFeatures::NetworkOutagesEnabled).skip_logged()
        );
    }

    #[test]
    fn engine_guard_behaves() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_pg_json()).unwrap();
        assert_eq!(
            require_engine(&info, DatabaseEngine::Pg),
            GuardOutcome::Proceed
        );
        assert!(require_engine(&info, DatabaseEngine::Mysql).skip_logged());
    }

    // ===== AWS Secrets Manager props builders =====

    fn sm_props(secret_id: &str) -> AwsSecretsManagerProps {
        AwsSecretsManagerProps {
            secret_id: secret_id.into(),
            region: Some("us-east-2".into()),
            endpoint: None,
            username_key: None,
            password_key: None,
        }
    }

    /// Every driver's string carries the plugin code, the secret id, and the
    /// region — and, crucially, no user/password, because the plugin injects the
    /// fetched credentials.
    #[test]
    fn sm_conn_strings_carry_the_plugin_secret_and_region() {
        let target = iam_target();
        let props = sm_props("my-secret");
        for conn_str in [
            props.tokio_conn_str(&target),
            props.sqlx_pg_url(&target),
            props.sqlx_mysql_url(&target),
        ] {
            assert!(
                conn_str.contains("wrapperPlugins=awsSecretsManager"),
                "{conn_str}"
            );
            assert!(
                conn_str.contains("secretsManagerSecretId=my-secret"),
                "{conn_str}"
            );
            assert!(
                conn_str.contains("secretsManagerRegion=us-east-2"),
                "{conn_str}"
            );
        }
    }

    /// No userinfo appears in any driver's string: the sqlx URLs have no `@`, and
    /// the tokio conn-str carries neither `user=` nor `password=`. Only the
    /// plugin-fetched credentials can authenticate.
    #[test]
    fn sm_conn_strings_omit_userinfo() {
        let target = iam_target();
        let props = sm_props("my-secret");

        let pg = props.sqlx_pg_url(&target);
        assert_eq!(pg.matches('@').count(), 0, "{pg}");
        let mysql = props.sqlx_mysql_url(&target);
        assert_eq!(mysql.matches('@').count(), 0, "{mysql}");

        let tokio = props.tokio_conn_str(&target);
        assert!(!tokio.contains("user="), "{tokio}");
        assert!(!tokio.contains("password="), "{tokio}");
    }

    /// Unlike IAM, Secrets Manager supplies a real password, so the MySQL URL must
    /// NOT request cleartext auth; it still requires TLS.
    #[test]
    fn sm_mysql_url_requires_tls_without_cleartext() {
        let props = sm_props("my-secret");
        let url = props.sqlx_mysql_url(&iam_target());
        assert!(url.contains("ssl-mode=required"), "{url}");
        assert!(!url.contains("allowsCleartextPassword"), "{url}");
    }

    /// The ARN form omits the region so the plugin resolves it from the ARN; the
    /// string must therefore carry the ARN as the secret id and no region key.
    #[test]
    fn sm_arn_props_omit_region() {
        let arn = "arn:aws:secretsmanager:us-west-2:123456789012:secret:MySecret-a1b2c3";
        let props = AwsSecretsManagerProps::with_arn(arn);
        let url = props.sqlx_pg_url(&iam_target());
        assert!(
            url.contains(&format!("secretsManagerSecretId={arn}")),
            "{url}"
        );
        assert!(!url.contains("secretsManagerRegion="), "{url}");
    }

    /// Optional endpoint and custom JSON key overrides reach the driver string.
    #[test]
    fn sm_optional_overrides_are_rendered() {
        let props = AwsSecretsManagerProps {
            secret_id: "my-secret".into(),
            region: Some("us-east-2".into()),
            endpoint: Some("https://secrets.example.com".into()),
            username_key: Some("db_user".into()),
            password_key: Some("db_pass".into()),
        };
        let url = props.sqlx_pg_url(&iam_target());
        assert!(
            url.contains("secretsManagerEndpoint=https://secrets.example.com"),
            "{url}"
        );
        assert!(
            url.contains("secretsManagerSecretUsernameProperty=db_user"),
            "{url}"
        );
        assert!(
            url.contains("secretsManagerSecretPasswordProperty=db_pass"),
            "{url}"
        );
    }
    // ===== Failover outcome classification =====
    //
    // `classify_sqlx_error` matches substrings of `FailoverError`'s `#[error]`
    // renderings, a coupling the compiler cannot enforce. A reword there would
    // compile fine and silently send every classification to `NotFailover` —
    // which two failover tests assert, so they would pass while verifying
    // nothing. These tests pin the contract against the real error types.

    use aws_advanced_rust_driver_wrapper_core::PluginError;
    use aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError;

    fn success_error() -> FailoverError {
        FailoverError::Success {
            cause: "connection reset".into(),
        }
    }

    fn transaction_unknown_error() -> FailoverError {
        FailoverError::TransactionStateUnknown {
            cause: "connection reset".into(),
        }
    }

    fn failed_error() -> FailoverError {
        FailoverError::Failed {
            cause: "all hosts unreachable".into(),
        }
    }

    /// A failover outcome as the Postgres sqlx boundary delivers it: the typed
    /// error carried as the `#[source]`, recoverable by downcast.
    fn as_typed_sqlx_error(failover: FailoverError) -> sqlx::Error {
        sqlx::Error::AnyDriverError(Box::new(failover))
    }

    /// A failover outcome as the MySQL sqlx boundary still delivers it: the
    /// typed error destroyed, only its rendering left in a `Protocol` string.
    fn as_flattened_sqlx_error(failover: FailoverError) -> sqlx::Error {
        sqlx::Error::Protocol(PluginError::Failover(failover).to_string())
    }

    #[test]
    fn classify_plugin_error_maps_every_variant() {
        assert_eq!(
            classify_plugin_error(&PluginError::Failover(success_error())),
            FailoverKind::Success
        );
        assert_eq!(
            classify_plugin_error(&PluginError::Failover(transaction_unknown_error())),
            FailoverKind::TransactionStateUnknown
        );
        assert_eq!(
            classify_plugin_error(&PluginError::Failover(failed_error())),
            FailoverKind::Failed
        );
    }

    #[test]
    fn classify_plugin_error_treats_other_errors_as_not_failover() {
        let other = PluginError::Configuration("bad config".to_string());
        assert_eq!(classify_plugin_error(&other), FailoverKind::NotFailover);
    }

    /// The preferred path: no message parsing involved.
    #[test]
    fn classify_sqlx_error_downcasts_the_typed_failover_error() {
        assert_eq!(
            classify_sqlx_error(&as_typed_sqlx_error(success_error())),
            FailoverKind::Success
        );
        assert_eq!(
            classify_sqlx_error(&as_typed_sqlx_error(transaction_unknown_error())),
            FailoverKind::TransactionStateUnknown
        );
        assert_eq!(
            classify_sqlx_error(&as_typed_sqlx_error(failed_error())),
            FailoverKind::Failed
        );
    }

    /// The fallback path, still needed for MySQL. Delete alongside the fallback
    /// once both sqlx boundaries preserve the typed error.
    #[test]
    fn classify_sqlx_error_falls_back_to_the_rendered_message() {
        assert_eq!(
            classify_sqlx_error(&as_flattened_sqlx_error(success_error())),
            FailoverKind::Success
        );
        assert_eq!(
            classify_sqlx_error(&as_flattened_sqlx_error(failed_error())),
            FailoverKind::Failed
        );
    }

    /// On the fallback path the transaction-unknown rendering also contains
    /// "failover succeeded", so the order of the checks decides the answer. A
    /// misclassification turns `TransactionStateUnknown` assertions into
    /// `Success` ones.
    #[test]
    fn classify_sqlx_error_fallback_prefers_transaction_unknown_over_success() {
        let rendered = PluginError::Failover(transaction_unknown_error()).to_string();
        assert!(
            rendered.contains("failover succeeded"),
            "precondition: both renderings share this phrase, which is why order matters"
        );
        assert_eq!(
            classify_sqlx_error(&sqlx::Error::Protocol(rendered)),
            FailoverKind::TransactionStateUnknown
        );
    }

    #[test]
    fn classify_sqlx_error_treats_a_plain_driver_error_as_not_failover() {
        assert_eq!(
            classify_sqlx_error(&sqlx::Error::Protocol(
                "connection closed by peer".to_string()
            )),
            FailoverKind::NotFailover
        );
    }

    // ===== TLS =====

    #[test]
    fn certificate_hostname_strips_only_the_proxy_alias() {
        // Dialing through the alias verifies against the name RDS certifies.
        assert_eq!(
            certificate_hostname("instance-1.xyz.us-east-2.rds.amazonaws.com.proxied"),
            "instance-1.xyz.us-east-2.rds.amazonaws.com"
        );
        // A direct host keeps its full name, so its check is never weakened.
        assert_eq!(
            certificate_hostname("instance-1.xyz.us-east-2.rds.amazonaws.com"),
            "instance-1.xyz.us-east-2.rds.amazonaws.com"
        );
        // The suffix is only honored at the end, not anywhere in the name.
        assert_eq!(
            certificate_hostname("proxied.xyz.us-east-2.rds.amazonaws.com"),
            "proxied.xyz.us-east-2.rds.amazonaws.com"
        );
    }

    // ===== Failover connection strings =====

    #[test]
    fn proxied_host_pattern_uses_the_proxied_suffix_and_port() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_pg_json()).unwrap();
        assert_eq!(
            proxied_host_pattern(&info).unwrap(),
            "?.xyz.us-east-2.rds.amazonaws.com.proxied:8666"
        );
    }

    /// `?` and `:` are reserved in a URL query value. If they survive unencoded
    /// the wrapper receives a truncated `clusterInstanceHostPattern`, topology
    /// resolves to the real instance endpoints instead of the proxied ones, and
    /// the whole proxied suite silently stops injecting faults.
    #[test]
    fn encode_query_value_escapes_the_pattern_metacharacters() {
        assert_eq!(
            encode_query_value("?.host.example.com:8666"),
            "%3F.host.example.com%3A8666"
        );
        assert_eq!(encode_query_value("plain"), "plain");
    }

    fn failover_target() -> Target {
        Target {
            host: "instance-1.xyz.us-east-2.rds.amazonaws.com.proxied".into(),
            port: 8666,
            user: "test_user".into(),
            password: "secret".into(),
            dbname: "test_db".into(),
        }
    }

    const TEST_PATTERN: &str = "?.xyz.us-east-2.rds.amazonaws.com.proxied:8666";

    #[test]
    fn failover_conn_str_percent_encodes_the_pattern_on_the_url_paths() {
        let target = failover_target();
        let extra = [("failoverMode", "strict-reader")];

        for driver in [TestDriver::SqlxPostgres, TestDriver::SqlxMysql] {
            let url = failover_conn_str(driver, &target, TEST_PATTERN, &extra);
            assert!(
                url.contains(
                    "clusterInstanceHostPattern=%3F.xyz.us-east-2.rds.amazonaws.com.proxied%3A8666"
                ),
                "{driver:?} did not percent-encode the pattern: {url}"
            );
            assert!(url.contains("wrapperPlugins=failover"), "{url}");
            assert!(url.contains("failoverMode=strict-reader"), "{url}");
        }

        assert!(
            failover_conn_str(TestDriver::SqlxPostgres, &target, TEST_PATTERN, &extra)
                .starts_with("postgres://")
        );
        assert!(
            failover_conn_str(TestDriver::SqlxMysql, &target, TEST_PATTERN, &extra)
                .starts_with("mysql://")
        );
    }

    /// The tokio path is libpq `key=value`, which does NOT percent-decode. The
    /// pattern must therefore be passed through verbatim — percent-encoding it
    /// here would send the literal `%3F` to the wrapper.
    #[test]
    fn failover_conn_str_passes_the_pattern_verbatim_on_the_libpq_path() {
        let conn_str = failover_conn_str(
            TestDriver::TokioPostgres,
            &failover_target(),
            TEST_PATTERN,
            &[("failoverTimeoutMs", "1000")],
        );
        assert!(
            conn_str.contains(&format!("clusterInstanceHostPattern={TEST_PATTERN}")),
            "{conn_str}"
        );
        assert!(!conn_str.contains("%3F"), "{conn_str}");
        assert!(conn_str.contains("wrapperPlugins=failover"), "{conn_str}");
        assert!(conn_str.contains("failoverTimeoutMs=1000"), "{conn_str}");
        assert!(conn_str.contains("sslmode=require"), "{conn_str}");
    }

    // ===== RDS-Proxy-shaped endpoint =====

    /// `failover_disabled_for_rds_proxy_endpoint` rests entirely on the wrapper
    /// classifying this hostname as an RDS Proxy endpoint, which it decides by
    /// regex. The prefix here must also stay in sync with
    /// `RDS_PROXY_SHAPED_ALIAS_PREFIX` on the Java host side, which nothing but a
    /// comment enforces — so pin both the shape and the classification.
    #[test]
    fn rds_proxy_shaped_host_is_classified_as_a_proxy_endpoint() {
        use aws_advanced_rust_driver_wrapper_core::rds_utils;

        let info: TestEnvironmentInfo = serde_json::from_str(aurora_pg_json()).unwrap();
        let target = rds_proxy_shaped_target(&info).unwrap();

        assert_eq!(
            target.host,
            "test-proxy.proxy-xyz.us-east-2.rds.amazonaws.com"
        );
        assert_eq!(target.port, 8666, "must reach the per-instance Toxiproxy");
        assert!(
            rds_utils::is_rds_proxy_dns(&target.host),
            "'{}' must classify as an RDS Proxy endpoint, or the test proves nothing",
            target.host
        );
        // Sanity check the other direction: a plain instance endpoint must not
        // be mistaken for a proxy, or the assertion above would be vacuous.
        assert!(!rds_utils::is_rds_proxy_dns(
            "instance-1.xyz.us-east-2.rds.amazonaws.com"
        ));
    }
}
