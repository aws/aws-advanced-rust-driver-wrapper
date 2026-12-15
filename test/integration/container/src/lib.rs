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

use aws_advanced_rust_wrapper_core::connection_props::encode_userinfo;
use rustls::crypto::aws_lc_rs;
use rustls::{ClientConfig, RootCertStore};
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_postgres::tls::MakeTlsConnect;

pub mod aurora_util;
pub mod toxiproxy;

// ===== Host <-> container contract (TEST_ENV_INFO_JSON) =====
//
// The Java host emits camelCase keys and many more fields than these structs
// model; unknown fields are ignored, so only the needed subset appears here.

/// Top-level environment info passed from the host.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestEnvironmentInfo {
    /// The request that produced this environment (engine, deployment, features).
    pub request: TestEnvironmentRequest,
    /// AWS region the database was provisioned in. `None` for deployments the
    /// host does not provision in AWS (e.g. `DOCKER`), emitted as JSON `null`.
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
    /// Global cluster identifier. Present only for the `AuroraGlobal`
    /// deployment; `None` otherwise.
    #[serde(default)]
    pub global_cluster_identifier: Option<String>,
    /// The global database's own endpoint, which carries no region in its DNS
    /// name and follows the writer across a switchover. `None` when the engine
    /// version published none.
    #[serde(default)]
    pub global_cluster_endpoint: Option<String>,
    /// The secondary region. `region` remains the primary region — where the
    /// writer was when the environment was built, which a switchover moves.
    #[serde(default)]
    pub secondary_region: Option<String>,
    #[serde(default)]
    pub secondary_cluster_identifier: Option<String>,
    /// The secondary region's cluster, in the same shape as `database_info`.
    /// Carries its own instance endpoint suffix, which differs from the
    /// primary's and cannot be derived from it.
    #[serde(default)]
    pub secondary_database_info: Option<TestDatabaseInfo>,
    /// Toxiproxy-fronted connection info for the secondary region.
    #[serde(default)]
    pub secondary_proxy_database_info: Option<TestProxyDatabaseInfo>,
    /// RDS cluster/database identifier, used as the `DBClusterIdentifier` for
    /// RDS SDK calls (e.g. triggering a failover). `None` for deployments the
    /// host does not provision in AWS.
    #[serde(default)]
    pub rds_db_name: Option<String>,
    #[serde(default)]
    pub database_engine_version: Option<String>,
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
    /// An Aurora global database: a regional cluster in `region` plus one in
    /// `secondary_region`, under a single global cluster. A secondary region
    /// holds no writer, so nothing that assumes a local writer applies.
    AuroraGlobal,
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
    /// The environment is a two-region Aurora global database. Always arrives
    /// with the `AuroraGlobal` deployment; separate because the deployment says
    /// what was provisioned and this says a cross-region test can run.
    GlobalDatabase,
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
    /// build the `cluster_instance_host_pattern`. `None` when the host did not set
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
    /// Errors for deployments without one, where the host emits JSON `null`.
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

    /// Build a `Target` pointing at a specific proxied instance, by index into
    /// the proxy database's instance list.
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

    /// Build a `Target` pointing at a specific non-proxied instance, by index
    /// into the real instance list.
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

    /// Build a `Target` for one named instance of a global database, in either
    /// region, optionally through its Toxiproxy endpoint.
    ///
    /// By instance id, not index: the regions' instance lists are independent.
    pub fn from_gdb_instance(
        info: &TestEnvironmentInfo,
        region: GdbRegion,
        instance_id: &str,
        proxied: bool,
    ) -> Result<Self, BoxError> {
        let db = gdb_database_info(info, region, proxied)?;
        let instance = db
            .instances
            .iter()
            .find(|i| i.instance_id.eq_ignore_ascii_case(instance_id))
            .ok_or_else(|| {
                format!(
                    "instance '{instance_id}' not published for the {region:?} region (have: {:?})",
                    db.instances
                        .iter()
                        .map(|i| i.instance_id.as_str())
                        .collect::<Vec<_>>()
                )
            })?;
        Ok(Self {
            host: instance.host.clone(),
            port: instance.port,
            user: db.username.clone(),
            password: db.password.clone(),
            dbname: db.default_db_name.clone(),
        })
    }

    /// Build a `Target` for one region's reader (read-only) cluster endpoint,
    /// optionally through its Toxiproxy endpoint.
    ///
    /// Use this when a test cares which region it lands in rather than which
    /// host; [`Target::from_gdb_instance`] when it must know the host.
    pub fn from_gdb_reader_endpoint(
        info: &TestEnvironmentInfo,
        region: GdbRegion,
        proxied: bool,
    ) -> Result<Self, BoxError> {
        let db = gdb_database_info(info, region, proxied)?;
        let host = db
            .cluster_read_only_endpoint
            .as_ref()
            .filter(|ep| !ep.is_empty())
            .ok_or_else(|| {
                format!("no reader cluster endpoint published for the {region:?} region")
            })?;
        Ok(Self {
            host: host.clone(),
            port: db.cluster_read_only_endpoint_port,
            user: db.username.clone(),
            password: db.password.clone(),
            dbname: db.default_db_name.clone(),
        })
    }

    /// Build a `Target` for one region's writer cluster endpoint, optionally
    /// through its Toxiproxy endpoint.
    ///
    /// Every region's accepts a connection; only the primary's is writable.
    pub fn from_gdb_writer_endpoint(
        info: &TestEnvironmentInfo,
        region: GdbRegion,
        proxied: bool,
    ) -> Result<Self, BoxError> {
        let db = gdb_database_info(info, region, proxied)?;
        let host = db
            .cluster_endpoint
            .as_ref()
            .filter(|ep| !ep.is_empty())
            .ok_or_else(|| {
                format!("no writer cluster endpoint published for the {region:?} region")
            })?;
        Ok(Self {
            host: host.clone(),
            port: db.cluster_endpoint_port,
            user: db.username.clone(),
            password: db.password.clone(),
            dbname: db.default_db_name.clone(),
        })
    }

    /// Build a `Target` for the global database's own endpoint, which spans both
    /// regions and follows the writer.
    ///
    /// `Ok(None)` when the engine version published no such endpoint, so a caller
    /// can skip rather than fail. Port and credentials come from the primary
    /// region, which is where the endpoint is published. There is no proxied
    /// variant: Toxiproxy containers are created per region.
    pub fn from_global_cluster_endpoint(
        info: &TestEnvironmentInfo,
    ) -> Result<Option<Self>, BoxError> {
        let Some(host) = info
            .global_cluster_endpoint
            .as_deref()
            .filter(|ep| !ep.is_empty())
        else {
            return Ok(None);
        };
        let db = gdb_database_info(info, GdbRegion::Primary, false)?;
        Ok(Some(Self {
            host: host.to_string(),
            port: db.cluster_endpoint_port,
            user: db.username.clone(),
            password: db.password.clone(),
            dbname: db.default_db_name.clone(),
        }))
    }
}

// ===== Global database (two-region) helpers =====

/// Which region of a global database a host belongs to.
///
/// `Primary` is the region named by `TestEnvironmentInfo::region`, where the
/// writer was when the environment was built. A switchover moves the writer
/// without moving this label.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GdbRegion {
    Primary,
    Secondary,
}

impl GdbRegion {
    /// Both regions, primary first.
    pub const ALL: [GdbRegion; 2] = [GdbRegion::Primary, GdbRegion::Secondary];

    /// The other region.
    pub fn other(self) -> GdbRegion {
        match self {
            GdbRegion::Primary => GdbRegion::Secondary,
            GdbRegion::Secondary => GdbRegion::Primary,
        }
    }
}

/// The AWS region id for one side of a global database.
pub fn gdb_region_name(info: &TestEnvironmentInfo, region: GdbRegion) -> Result<&str, BoxError> {
    match region {
        GdbRegion::Primary => info
            .region
            .as_deref()
            .ok_or_else(|| "region missing from TEST_ENV_INFO_JSON".into()),
        GdbRegion::Secondary => info.secondary_region.as_deref().ok_or_else(|| {
            "secondaryRegion missing from TEST_ENV_INFO_JSON (not an AURORA_GLOBAL environment?)"
                .into()
        }),
    }
}

/// The `TestDatabaseInfo` for one side of a global database, real or proxied.
fn gdb_database_info(
    info: &TestEnvironmentInfo,
    region: GdbRegion,
    proxied: bool,
) -> Result<&TestDatabaseInfo, BoxError> {
    match (region, proxied) {
        (GdbRegion::Primary, false) => Ok(&info.database_info),
        (GdbRegion::Primary, true) => info
            .proxy_database_info
            .as_ref()
            .map(|p| &p.database_info)
            .ok_or_else(|| "proxyDatabaseInfo missing (is NETWORK_OUTAGES_ENABLED set?)".into()),
        (GdbRegion::Secondary, false) => info
            .secondary_database_info
            .as_ref()
            .ok_or_else(|| "secondaryDatabaseInfo missing from TEST_ENV_INFO_JSON".into()),
        (GdbRegion::Secondary, true) => info
            .secondary_proxy_database_info
            .as_ref()
            .map(|p| &p.database_info)
            .ok_or_else(|| "secondaryProxyDatabaseInfo missing from TEST_ENV_INFO_JSON".into()),
    }
}

/// Build the `global_cluster_instance_host_patterns` value from the environment's
/// real endpoints: one bracketed template per region, with its port.
///
/// For example
/// `[us-east-2]?.abc.us-east-2.rds.amazonaws.com:5432,[us-west-2]?.xyz.us-west-2.rds.amazonaws.com:5432`.
///
/// The instance endpoint suffix differs per region, which is why the property
/// takes a list at all.
pub fn global_instance_host_patterns(info: &TestEnvironmentInfo) -> Result<String, BoxError> {
    build_host_patterns(info, false)
}

/// As [`global_instance_host_patterns`], but from the Toxiproxy endpoints, for
/// the tests that cut connectivity.
pub fn global_proxy_instance_host_patterns(info: &TestEnvironmentInfo) -> Result<String, BoxError> {
    build_host_patterns(info, true)
}

fn build_host_patterns(info: &TestEnvironmentInfo, proxied: bool) -> Result<String, BoxError> {
    let mut patterns = Vec::with_capacity(GdbRegion::ALL.len());
    for region in GdbRegion::ALL {
        let region_name = gdb_region_name(info, region)?;
        let db = gdb_database_info(info, region, proxied)?;
        let suffix = db.instance_endpoint_suffix.as_deref().ok_or_else(|| {
            format!("no instance endpoint suffix published for region '{region_name}'")
        })?;
        // The per-instance port, not instance_endpoint_port: each proxied
        // instance has its own Toxiproxy listen port.
        let port = db
            .instances
            .first()
            .map(|i| i.port)
            .ok_or_else(|| format!("no instances published for region '{region_name}'"))?;
        patterns.push(format!("[{region_name}]?.{suffix}:{port}"));
    }
    Ok(patterns.join(","))
}

// ===== TLS =====

/// Build a rustls `ClientConfig` trusting the RDS CA bundle. Used by the
/// tokio-postgres path (sqlx handles TLS via the connection URL).
///
/// The config names its provider explicitly, so it does not depend on rustls
/// resolving one from crate features. The one-time install covers any other
/// code in the process that builds a config without naming one.
pub fn rustls_config() -> Result<ClientConfig, BoxError> {
    static INSTALL_CRYPTO_PROVIDER: std::sync::Once = std::sync::Once::new();
    INSTALL_CRYPTO_PROVIDER.call_once(|| {
        // Errs only if another provider is already installed, which is equally fine.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });

    let mut root_store = RootCertStore::empty();
    let pem = std::fs::read(RDS_CA_BUNDLE)?;
    let mut reader = BufReader::new(pem.as_slice());
    for cert in rustls_pemfile::certs(&mut reader) {
        let _ = root_store.add(cert?);
    }
    Ok(
        ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(root_store)
            .with_no_client_auth(),
    )
}

/// TLS connector for connections that go through a Toxiproxy endpoint: trusts
/// the RDS CA bundle and verifies the hostname.
///
/// native-tls rather than rustls because the handshake needs the hostname
/// substitution [`ProxiedTlsConnector`] performs.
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
/// Only for the RDS-Proxy-shaped alias from [`rds_proxy_shaped_target`]: no
/// certificate can carry that name. Chain, signature and expiry still verify.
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
/// Toxiproxy forwards TCP and terminates no TLS, so the certificate on the wire
/// is the one issued for the un-suffixed host.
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
/// dialed. Only the proxy alias suffix is removed; every other name is as-is.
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
/// an empty `wrapper_plugins=` (see the module note above).
pub fn sqlx_pg_url(target: &Target) -> String {
    format!(
        "postgres://{}:{}@{}:{}/{}?sslmode=require&wrapper_plugins=",
        target.user, target.password, target.host, target.port, target.dbname
    )
}

/// `mysql://` URL for the sqlx-mysql wrapper, with plugins disabled via an empty
/// `wrapper_plugins=`.
pub fn sqlx_mysql_url(target: &Target) -> String {
    format!(
        "mysql://{}:{}@{}:{}/{}?wrapper_plugins=",
        target.user, target.password, target.host, target.port, target.dbname
    )
}

// ===== IAM authentication =====

/// Quote a libpq `key=value` value the way the tokio-postgres parser expects.
///
/// A bare empty value swallows the following token: `password= dbname=d` parses
/// as the password `"dbname=d"` with no database set.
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
            ("wrapper_plugins", "iam"),
            ("iam_region", self.iam_region.as_str()),
        ];
        if let Some(iam_host) = &self.iam_host {
            props.push(("iam_host", iam_host.as_str()));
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

    /// `mysql://` URL for the sqlx-mysql wrapper. `allows_cleartext_password` is
    /// required: the IAM token travels in the password field and RDS answers with an
    /// auth switch to `mysql_clear_password`, which sqlx refuses otherwise.
    /// `ssl-mode=required` is explicit because that password is sent in the clear.
    pub fn sqlx_mysql_url(&self, target: &Target) -> String {
        format!(
            "mysql://{}:{}@{}:{}/{}?ssl-mode=required&allows_cleartext_password=true&{}",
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
/// configuration.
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
        !described.contains("Unknown plugin code")
            && !described.contains("plugin is not available"),
        "the IAM plugin is not compiled in — the integration-test crate needs the \
         `iam` cargo feature: {described}"
    );
}

// ===== Wrapper-enabled connection builders =====
//
// The plain builders above force `wrapper_plugins=` (no plugins); these enable a
// chosen plugin chain plus optional extra wrapper properties.

/// A wrapper plugin chain plus extra wrapper properties to apply to a connection.
#[derive(Debug, Clone, Default)]
pub struct WrapperOpts {
    /// Value for `wrapper_plugins` (e.g. `"initial_connection"`). Empty = no plugins.
    pub plugins: String,
    /// Extra wrapper properties as `(key, value)` pairs (e.g.
    /// `("endpoint_substitution_role", "none")`).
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
    /// `wrapper_plugins`. The result never starts with `&`.
    fn query_params(&self) -> String {
        let mut params = format!("wrapper_plugins={}", self.plugins);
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
        "host={} port={} user={} password={} dbname={} sslmode=require wrapper_plugins={}",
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

/// The `aws_secrets_manager` plugin fetches the database credentials from an AWS
/// Secrets Manager secret and injects them as the connection user/password.
/// Tests create the secret in-test (see [`SecretFixture`]) and connect with no
/// user/password, so only the fetched credentials can authenticate.
#[derive(Debug, Clone)]
pub struct AwsSecretsManagerProps {
    /// The secret name or ARN (`secrets_manager_secret_id`).
    pub secret_id: String,
    /// The region (`secrets_manager_region`). `None` lets the plugin resolve it
    /// from the secret ARN, or fall back to its own default.
    pub region: Option<String>,
    /// Optional custom Secrets Manager endpoint (`secrets_manager_endpoint`).
    pub endpoint: Option<String>,
    /// Optional JSON key holding the username (`secrets_manager_secret_username_property`).
    pub username_key: Option<String>,
    /// Optional JSON key holding the password (`secrets_manager_secret_password_property`).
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

    /// The wrapper-owned properties every Secrets Manager case adds. Credentials
    /// are injected by the plugin, so no user/password appears here.
    fn wrapper_props(&self) -> Vec<(&'static str, &str)> {
        let mut props = vec![("wrapper_plugins", "aws_secrets_manager")];
        props.push(("secrets_manager_secret_id", self.secret_id.as_str()));
        if let Some(region) = &self.region {
            props.push(("secrets_manager_region", region.as_str()));
        }
        if let Some(endpoint) = &self.endpoint {
            props.push(("secrets_manager_endpoint", endpoint.as_str()));
        }
        if let Some(username_key) = &self.username_key {
            props.push((
                "secrets_manager_secret_username_property",
                username_key.as_str(),
            ));
        }
        if let Some(password_key) = &self.password_key {
            props.push((
                "secrets_manager_secret_password_property",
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
    /// injects the fetched credentials.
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
    /// the fetched credentials) and no `allows_cleartext_password`: unlike IAM,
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
/// real RDS/Aurora environments, which guarantees valid AWS credentials for the
/// SDK calls these tests make.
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
/// `us-east-1` as a last resort (matching the plugin's default). The
/// environment always carries a region when the SECRETS_MANAGER+IAM features
/// are present, so the fallback is only defensive.
pub fn secrets_manager_region(info: &TestEnvironmentInfo) -> String {
    info.region
        .clone()
        .unwrap_or_else(|| "us-east-1".to_string())
}

/// Assert a failed Secrets Manager connection was not caused by the plugin
/// being absent (the `aws-secrets-manager` cargo feature is missing).
pub fn assert_secrets_manager_plugin_present(error: &BoxError) {
    let described = describe_error(error.as_ref());
    assert!(
        !described.contains("Unknown plugin code")
            && !described.contains("plugin is not available"),
        "the Secrets Manager plugin is not compiled in — the integration-test crate \
         needs the `aws-secrets-manager` cargo feature: {described}"
    );
}

/// A Secrets Manager secret provisioned for the lifetime of a test.
///
/// Teardown is an explicit [`delete`](SecretFixture::delete) because `Drop`
/// cannot be async. The name is unique per run (`aws-rust-wrapper-it-sm-<uuid>`),
/// so a secret leaked by a panicking test is self-identifying.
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

    /// The secret's name (usable as `secrets_manager_secret_id`).
    pub fn secret_id(&self) -> &str {
        &self.secret_id
    }

    /// The secret's ARN (usable as `secrets_manager_secret_id`; the region is
    /// parsed from it when no explicit region is supplied).
    pub fn arn(&self) -> &str {
        &self.arn
    }

    /// Delete the secret; call this at the end of each test. Force-deletes
    /// without recovery, so no recovery window lingers.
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
///
/// Returns `None` for unsupported (deployment, engine) combinations.
pub fn instance_id_sql(
    engine: DatabaseEngine,
    deployment: DatabaseEngineDeployment,
) -> Option<&'static str> {
    use DatabaseEngine::*;
    use DatabaseEngineDeployment::*;
    match (deployment, engine) {
        // A global database's regional members are Aurora clusters, so the same
        // query identifies the instance in either region.
        (Aurora | AuroraGlobal, Pg) => Some("SELECT pg_catalog.aurora_db_instance_identifier()"),
        (Aurora | AuroraGlobal, Mysql) => Some("SELECT @@aurora_server_id as id"),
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
        // connection landed on proves nothing.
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
    ///
    /// Writes to stderr rather than `log`: this crate cannot assume the test
    /// binary installed a logger.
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

/// Require a deployment that has a single connection target.
///
/// [`Target::from_env_info`] resolves one endpoint for the whole environment; a
/// global database has one per region and needs host patterns besides, so the
/// single-region suites cannot drive it.
pub fn require_single_region_target(info: &TestEnvironmentInfo) -> GuardOutcome {
    require_deployment_any(
        info,
        &[
            DatabaseEngineDeployment::Aurora,
            DatabaseEngineDeployment::RdsMultiAzCluster,
            DatabaseEngineDeployment::RdsMultiAzInstance,
        ],
    )
}

/// Require a two-region Aurora global database environment.
///
/// The secondary-topology check is not redundant: an environment can declare
/// itself global and still be missing the fields every global test reads.
pub fn require_global_database(info: &TestEnvironmentInfo) -> GuardOutcome {
    if info.request.deployment != DatabaseEngineDeployment::AuroraGlobal {
        return GuardOutcome::Skip(format!(
            "deployment {:?} is not AURORA_GLOBAL",
            info.request.deployment
        ));
    }
    if !info.has_feature(TestEnvironmentFeatures::GlobalDatabase) {
        return GuardOutcome::Skip("GLOBAL_DATABASE feature is not enabled".to_string());
    }
    if info.secondary_region.is_none() || info.secondary_database_info.is_none() {
        return GuardOutcome::Skip(
            "environment declares AURORA_GLOBAL but published no secondary-region topology"
                .to_string(),
        );
    }
    GuardOutcome::Proceed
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

/// How a blue/green connection authenticates. The non-`Password` variants omit from
/// the URL whatever their plugin supplies, so a successful connect proves it supplied it.
#[derive(Clone, Copy, Debug)]
pub enum BgAuth<'a> {
    Password,
    Iam { user: &'a str, region: &'a str },
    SecretsManager { secret_id: &'a str, region: &'a str },
}

impl BgAuth<'_> {
    fn plugins(&self) -> &'static str {
        match self {
            BgAuth::Password => "initial_connection,failover,bg",
            BgAuth::Iam { .. } => "initial_connection,failover,bg,iam",
            BgAuth::SecretsManager { .. } => "initial_connection,failover,bg,aws_secrets_manager",
        }
    }

    /// URL userinfo, empty where the plugin injects the credentials.
    fn userinfo(&self, target: &Target) -> String {
        match self {
            BgAuth::Password => format!(
                "{}:{}@",
                encode_userinfo(&target.user),
                encode_userinfo(&target.password)
            ),
            BgAuth::Iam { user, .. } => format!("{}@", encode_userinfo(user)),
            BgAuth::SecretsManager { .. } => String::new(),
        }
    }

    fn auth_query(&self) -> String {
        match self {
            BgAuth::Password => String::new(),
            BgAuth::Iam { region, .. } => format!("&iam_region={region}"),
            BgAuth::SecretsManager { secret_id, region } => {
                format!("&secrets_manager_secret_id={secret_id}&secrets_manager_region={region}")
            }
        }
    }

    /// IAM carries the token in the password field, so MySQL needs cleartext auth, and
    /// TLS is then explicit because that password goes over the wire in the clear.
    fn mysql_tls_opts(&self) -> &'static str {
        match self {
            BgAuth::Password => "",
            BgAuth::Iam { .. } => "ssl-mode=required&allows_cleartext_password=true&",
            BgAuth::SecretsManager { .. } => "ssl-mode=required&",
        }
    }
}

/// Build a connection URL with B/G plugins for the given driver + target, in the
/// given authentication mode.
///
/// Both Postgres drivers take the `postgres://` form: the wrapper parses
/// `wrapper_plugins` only out of URL query parameters.
pub fn bg_conn_str_with_auth(driver: TestDriver, target: &Target, auth: BgAuth<'_>) -> String {
    let userinfo = auth.userinfo(target);
    let plugins = auth.plugins();
    let auth_query = auth.auth_query();
    match driver {
        TestDriver::TokioPostgres | TestDriver::SqlxPostgres => format!(
            "postgres://{userinfo}{}:{}/{}?sslmode=require&wrapper_plugins={plugins}{auth_query}",
            target.host, target.port, target.dbname
        ),
        TestDriver::SqlxMysql => format!(
            "mysql://{userinfo}{}:{}/{}?{}wrapper_plugins={plugins}{auth_query}",
            target.host,
            target.port,
            target.dbname,
            auth.mysql_tls_opts()
        ),
    }
}

/// Authentication mode for the switchover test, from `BG_AUTH_MODE`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BgAuthMode {
    Password,
    Iam,
}

/// An unrecognized value is a host misconfiguration: falling back to a password
/// would report a pass for an authentication path the cell never exercised.
pub fn bg_auth_mode() -> BgAuthMode {
    match std::env::var("BG_AUTH_MODE") {
        Err(_) => BgAuthMode::Password,
        Ok(value) => match value.trim() {
            "" | "password" => BgAuthMode::Password,
            "iam" => BgAuthMode::Iam,
            other => panic!("BG_AUTH_MODE must be \"password\" or \"iam\", got {other:?}"),
        },
    }
}

/// Whether the blue/green IAM cases apply. Pairs both requirements rather than reusing
/// [`iam_enabled`], which deliberately skips blue/green environments.
pub fn bg_iam_enabled(info: &TestEnvironmentInfo) -> bool {
    let guards = [
        require_feature(info, TestEnvironmentFeatures::BlueGreenDeployment),
        require_feature(info, TestEnvironmentFeatures::Iam),
        skip_for_feature(info, TestEnvironmentFeatures::Performance),
    ];
    !guards.into_iter().any(GuardOutcome::skip_logged)
}

/// Whether the blue/green Secrets Manager cases apply. `Iam` is required alongside
/// `SecretsManager` for the reason given on [`secrets_manager_enabled`].
pub fn bg_secrets_manager_enabled(info: &TestEnvironmentInfo) -> bool {
    let guards = [
        require_feature(info, TestEnvironmentFeatures::BlueGreenDeployment),
        require_feature(info, TestEnvironmentFeatures::SecretsManager),
        require_feature(info, TestEnvironmentFeatures::Iam),
        skip_for_feature(info, TestEnvironmentFeatures::Performance),
    ];
    !guards.into_iter().any(GuardOutcome::skip_logged)
}

// ===== Failover test helpers =====

/// Build the `cluster_instance_host_pattern` for the proxied topology:
/// `?.<proxied-instance-suffix>:<proxied-instance-port>`. The wrapper
/// substitutes each discovered instance id for `?`, so topology resolves to the
/// Toxiproxy endpoints. Requires `NETWORK_OUTAGES_ENABLED`.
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
/// `cluster_instance_host_pattern` value so it survives URL query parsing. The
/// wrapper percent-decodes query values, recovering the original pattern.
fn encode_query_value(value: &str) -> String {
    value.replace('?', "%3F").replace(':', "%3A")
}

/// Connection URL for a failover test: the failover plugin named by `plugins`,
/// a proxied `cluster_instance_host_pattern`, and any `extra` wrapper properties
/// appended as query parameters.
///
/// `plugins` is the `wrapper_plugins` value rather than a fixed `failover`, so
/// the same suite can drive either failover plugin; their mode properties differ
/// and belong in `extra`.
pub fn failover_conn_str(
    driver: TestDriver,
    target: &Target,
    host_pattern: &str,
    plugins: &str,
    extra: &[(&str, &str)],
) -> String {
    plugin_conn_str(driver, target, plugins, Some(host_pattern), extra)
}

/// Connection string for `driver` with the `plugins` chain, an optional
/// `cluster_instance_host_pattern`, and any `extra` wrapper properties.
///
/// Pass the proxied host pattern when the test cuts connectivity, so the hosts
/// read from the topology resolve to the Toxiproxy endpoints.
pub fn plugin_conn_str(
    driver: TestDriver,
    target: &Target,
    plugins: &str,
    host_pattern: Option<&str>,
    extra: &[(&str, &str)],
) -> String {
    let mut props: Vec<(&str, &str)> = vec![("wrapper_plugins", plugins)];
    if let Some(pattern) = host_pattern {
        props.push(("cluster_instance_host_pattern", pattern));
    }
    props.extend_from_slice(extra);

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
        ];
        for (k, v) in props {
            parts.push(format!("{k}={}", encode_libpq_value(v)));
        }
        return parts.join(" ");
    }

    let query = props
        .iter()
        .map(|(k, v)| format!("{k}={}", encode_query_value(v)))
        .collect::<Vec<_>>()
        .join("&");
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
/// The wrapper classifies RDS Proxy endpoints by hostname regex, so no real
/// resource is needed. The prefix must match `RDS_PROXY_SHAPED_ALIAS_PREFIX` in
/// the Java host, which registers the alias.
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
    aws_advanced_rust_wrapper_core::rds_utils::set_prepare_host_func(|host| {
        host.strip_suffix(".proxied").map(str::to_string)
    });
}

// ===== Global database test helpers =====

/// The dialect code that selects the global Aurora provider for this engine.
pub fn global_dialect_code(engine: DatabaseEngine) -> &'static str {
    match engine {
        DatabaseEngine::Pg => "global_aurora_pg",
        DatabaseEngine::Mysql => "global_aurora_mysql",
    }
}

/// Percent-encode the characters that are reserved in a URL query value but
/// appear in a `global_cluster_instance_host_patterns` value.
///
/// Beyond the `?` and `:` that [`encode_query_value`] handles, a global pattern
/// list carries `[`, `]` and `,`.
fn encode_gdb_patterns(value: &str) -> String {
    value
        .replace('?', "%3F")
        .replace(':', "%3A")
        .replace('[', "%5B")
        .replace(']', "%5D")
        .replace(',', "%2C")
}

// --- The GDB failover plugin's property vocabulary ---
//
// Spelled out rather than imported, so renaming a property on the
// implementation side fails these tests instead of silently following along.

/// Which region the application treats as home. Governs which of the two mode
/// properties applies.
pub const FAILOVER_HOME_REGION: &str = "failover_home_region";
/// The mode that applies while the home region holds the writer.
pub const ACTIVE_HOME_FAILOVER_MODE: &str = "active_home_failover_mode";
/// The mode that applies while the writer is somewhere else — the steady state
/// for an application deployed in a reader-only region.
pub const INACTIVE_HOME_FAILOVER_MODE: &str = "inactive_home_failover_mode";

/// Which hosts the GDB failover plugin may reconnect to, by region and role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GdbFailoverMode {
    StrictWriter,
    StrictHomeReader,
    StrictOutOfHomeReader,
    StrictAnyReader,
    HomeReaderOrWriter,
    OutOfHomeReaderOrWriter,
    AnyReaderOrWriter,
}

impl GdbFailoverMode {
    /// Every mode, for tests that sweep the whole set.
    pub const ALL: [GdbFailoverMode; 7] = [
        GdbFailoverMode::StrictWriter,
        GdbFailoverMode::StrictHomeReader,
        GdbFailoverMode::StrictOutOfHomeReader,
        GdbFailoverMode::StrictAnyReader,
        GdbFailoverMode::HomeReaderOrWriter,
        GdbFailoverMode::OutOfHomeReaderOrWriter,
        GdbFailoverMode::AnyReaderOrWriter,
    ];

    /// The property value for this mode.
    pub fn as_str(self) -> &'static str {
        match self {
            GdbFailoverMode::StrictWriter => "strict_writer",
            GdbFailoverMode::StrictHomeReader => "strict_home_reader",
            GdbFailoverMode::StrictOutOfHomeReader => "strict_out_of_home_reader",
            GdbFailoverMode::StrictAnyReader => "strict_any_reader",
            GdbFailoverMode::HomeReaderOrWriter => "home_reader_or_writer",
            GdbFailoverMode::OutOfHomeReaderOrWriter => "out_of_home_reader_or_writer",
            GdbFailoverMode::AnyReaderOrWriter => "any_reader_or_writer",
        }
    }

    /// The `(region, role)` landings this mode permits.
    ///
    /// Takes `writer_region` as well as `home` because the writer is not always
    /// in the home region; a table keyed on `home` alone could not express
    /// `strict_writer`.
    ///
    /// A set, not a single value: a non-strict mode permits several landings.
    /// `any_reader_or_writer` lists a writer in both regions even though only
    /// one exists — these are permitted landings, not a prediction.
    pub fn allowed(
        self,
        home: GdbRegion,
        writer_region: GdbRegion,
    ) -> Vec<(GdbRegion, aurora_util::InstanceRole)> {
        use aurora_util::InstanceRole::{Reader, Writer};
        let away = home.other();
        match self {
            GdbFailoverMode::StrictWriter => vec![(writer_region, Writer)],
            GdbFailoverMode::StrictHomeReader => vec![(home, Reader)],
            GdbFailoverMode::StrictOutOfHomeReader => vec![(away, Reader)],
            GdbFailoverMode::StrictAnyReader => vec![(home, Reader), (away, Reader)],
            GdbFailoverMode::HomeReaderOrWriter => vec![(writer_region, Writer), (home, Reader)],
            GdbFailoverMode::OutOfHomeReaderOrWriter => {
                vec![(writer_region, Writer), (away, Reader)]
            }
            GdbFailoverMode::AnyReaderOrWriter => vec![
                (home, Writer),
                (home, Reader),
                (away, Writer),
                (away, Reader),
            ],
        }
    }
}

/// How long a global-database connection waits for the first topology fetch.
///
/// Read only by the `initial_connection` plugin; set unconditionally because it
/// is harmless when the chain omits it.
///
/// Guarantees the first fetch finished, not that both regions were discovered.
const GDB_INITIAL_TOPOLOGY_WAIT_MS: &str = "10000";

/// Build a connection string for a global database test.
///
/// Pins `wrapper_dialect` so a region-filtering test cannot fail because dialect
/// detection did not fire; detection has its own test.
///
/// Uses a fresh `cluster_id` per call so no two connections share a topology cache
/// or monitor — the monitor is keyed by cluster id and ignores injected settings
/// once one exists, and nothing here can reset it between tests.
///
/// `patterns` is `global_cluster_instance_host_patterns`; `None` omits it, which must fail.
pub fn gdb_conn_str(
    driver: TestDriver,
    target: &Target,
    engine: DatabaseEngine,
    patterns: Option<&str>,
    plugins: &str,
    extra: &[(&str, &str)],
) -> String {
    let dialect = global_dialect_code(engine);
    // The libpq key=value parser REJECTS an unrecognized key, so a wrapper
    // property missing from `ALL_WRAPPER_PROPERTIES` fails the connection here.
    if driver == TestDriver::TokioPostgres {
        let mut parts = vec![
            format!("host={}", encode_libpq_value(&target.host)),
            format!("port={}", target.port),
            format!("user={}", encode_libpq_value(&target.user)),
            format!("password={}", encode_libpq_value(&target.password)),
            format!("dbname={}", encode_libpq_value(&target.dbname)),
            "sslmode=require".to_string(),
            // Encoded: an empty plugin list must reach the driver as `''`, since
            // a bare `wrapper_plugins=` swallows the next token as its value.
            format!("wrapper_plugins={}", encode_libpq_value(plugins)),
            format!("wrapper_dialect={dialect}"),
            format!("cluster_id=gdb-{}", uuid::Uuid::new_v4()),
            format!("wait_for_initial_topology_ms={GDB_INITIAL_TOPOLOGY_WAIT_MS}"),
        ];
        if let Some(patterns) = patterns {
            parts.push(format!(
                "global_cluster_instance_host_patterns={}",
                encode_libpq_value(patterns)
            ));
        }
        for (k, v) in extra {
            parts.push(format!("{k}={}", encode_libpq_value(v)));
        }
        return parts.join(" ");
    }

    let mut query = format!(
        "wrapper_plugins={plugins}&wrapper_dialect={dialect}&cluster_id=gdb-{}\
         &wait_for_initial_topology_ms={GDB_INITIAL_TOPOLOGY_WAIT_MS}",
        uuid::Uuid::new_v4()
    );
    if let Some(patterns) = patterns {
        query.push_str(&format!(
            "&global_cluster_instance_host_patterns={}",
            encode_gdb_patterns(patterns)
        ));
    }
    for (k, v) in extra {
        query.push_str(&format!("&{k}={}", encode_query_value(v)));
    }
    match driver {
        TestDriver::SqlxMysql => format!(
            "mysql://{}:{}@{}:{}/{}?ssl-mode=required&{}",
            target.user, target.password, target.host, target.port, target.dbname, query
        ),
        _ => format!(
            "postgres://{}:{}@{}:{}/{}?sslmode=require&{}",
            target.user, target.password, target.host, target.port, target.dbname, query
        ),
    }
}

/// Which failover outcome the wrapper reported.
///
/// The plugin signals an outcome by returning a `FailoverError`, so a test
/// asserts on the kind of error it got back rather than on a success value.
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
    err: &aws_advanced_rust_wrapper_core::failover_error::FailoverError,
) -> FailoverKind {
    use aws_advanced_rust_wrapper_core::failover_error::FailoverError;
    match err {
        FailoverError::Success { .. } => FailoverKind::Success,
        FailoverError::TransactionStateUnknown { .. } => FailoverKind::TransactionStateUnknown,
        FailoverError::Failed { .. } => FailoverKind::Failed,
        _ => panic!("unrecognized failover outcome, FailoverKind needs a new kind: {err}"),
    }
}

/// Classify an `Error`, which is what the tokio-postgres path returns
/// directly from its public API.
pub fn classify_wrapper_error(err: &aws_advanced_rust_wrapper_core::Error) -> FailoverKind {
    use aws_advanced_rust_wrapper_core::Error;
    match err {
        Error::Failover(fo) => failover_error_kind(fo),
        _ => FailoverKind::NotFailover,
    }
}

/// Classify a `sqlx::Error` from either sqlx path.
///
/// Prefers downcasting the `FailoverError` out of the error's `#[source]`.
/// Falls back to matching the rendered message because MySQL still flattens to
/// `Error::Protocol(<display>)`; drop the fallback once it stops.
pub fn classify_sqlx_error(err: &sqlx::Error) -> FailoverKind {
    use aws_advanced_rust_wrapper_core::failover_error::FailoverError;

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
    /// are explicitly `null`, as the host never sets them for this deployment.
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

    /// The host serializes with inclusion `ALWAYS`, so a field it never set
    /// arrives as an explicit `null`. `#[serde(default)]` covers only the
    /// absent case.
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
        // sqlx disables plugins via the wrapper's own key `wrapper_plugins=`
        // (empty = no plugins).
        assert!(sqlx_pg_url(&target).contains("wrapper_plugins="));
        assert!(!sqlx_pg_url(&target).contains("plugins=none"));
        assert!(sqlx_mysql_url(&target).contains("wrapper_plugins="));
        assert!(!tokio_conn_str(&target).contains("wrapper_plugins"));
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

    /// An unquoted empty libpq value consumes the key that follows it:
    /// `password= dbname=d` yields the password `"dbname=d"` and no database.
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
            assert!(conn_str.contains("wrapper_plugins=iam"), "{conn_str}");
            assert!(conn_str.contains("iam_region=us-east-2"), "{conn_str}");
            assert!(!conn_str.contains("iam_host"), "{conn_str}");
        }
        // The MySQL path needs both, or the token is refused or sent unencrypted.
        assert!(
            props
                .sqlx_mysql_url(&target)
                .contains("allows_cleartext_password=true")
        );
        assert!(props.sqlx_mysql_url(&target).contains("ssl-mode=required"));
    }

    /// The IP-address case connects to an address while the token must be signed for
    /// the hostname, so `iam_host` has to reach every driver's string.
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
                .contains("iam_host=instance-1.xyz.us-east-2.rds.amazonaws.com")
        );
        assert!(
            props
                .sqlx_pg_url(&target)
                .contains("iam_host=instance-1.xyz.us-east-2.rds.amazonaws.com")
        );
        assert!(
            props
                .sqlx_mysql_url(&target)
                .contains("iam_host=instance-1.xyz.us-east-2.rds.amazonaws.com")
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
        let opts = WrapperOpts::with_plugins("initial_connection")
            .prop("endpoint_substitution_role", "none")
            .prop("initial_connection_host_selector_strategy", "round_robin");

        let pg = sqlx_pg_url_with_opts(&target, &opts);
        assert!(pg.contains("wrapper_plugins=initial_connection"));
        assert!(pg.contains("endpoint_substitution_role=none"));
        assert!(pg.contains("initial_connection_host_selector_strategy=round_robin"));
        assert!(pg.contains("sslmode=require"));

        let mysql = sqlx_mysql_url_with_opts(&target, &opts);
        assert!(mysql.contains("wrapper_plugins=initial_connection"));
        assert!(mysql.contains("endpoint_substitution_role=none"));

        let tokio = tokio_conn_str_with_opts(&target, &opts);
        assert!(tokio.contains("wrapper_plugins=initial_connection"));
        assert!(tokio.contains("endpoint_substitution_role=none"));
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
        let opts = WrapperOpts::with_plugins("initial_connection");
        // No extra props -> query ends right after the plugins value.
        assert!(
            sqlx_pg_url_with_opts(&target, &opts).ends_with("wrapper_plugins=initial_connection")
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
    /// region.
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
                conn_str.contains("wrapper_plugins=aws_secrets_manager"),
                "{conn_str}"
            );
            assert!(
                conn_str.contains("secrets_manager_secret_id=my-secret"),
                "{conn_str}"
            );
            assert!(
                conn_str.contains("secrets_manager_region=us-east-2"),
                "{conn_str}"
            );
        }
    }

    /// No userinfo appears in any driver's string, so only the plugin-fetched
    /// credentials can authenticate.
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
        assert!(!url.contains("allows_cleartext_password"), "{url}");
    }

    /// The ARN form omits the region so the plugin resolves it from the ARN; the
    /// string must therefore carry the ARN as the secret id and no region key.
    #[test]
    fn sm_arn_props_omit_region() {
        let arn = "arn:aws:secretsmanager:us-west-2:123456789012:secret:MySecret-a1b2c3";
        let props = AwsSecretsManagerProps::with_arn(arn);
        let url = props.sqlx_pg_url(&iam_target());
        assert!(
            url.contains(&format!("secrets_manager_secret_id={arn}")),
            "{url}"
        );
        assert!(!url.contains("secrets_manager_region="), "{url}");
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
            url.contains("secrets_manager_endpoint=https://secrets.example.com"),
            "{url}"
        );
        assert!(
            url.contains("secrets_manager_secret_username_property=db_user"),
            "{url}"
        );
        assert!(
            url.contains("secrets_manager_secret_password_property=db_pass"),
            "{url}"
        );
    }

    // ===== Blue/green connection URLs =====

    /// A password carrying URL-reserved characters, so the encoding is observable.
    fn bg_target() -> Target {
        Target {
            host: "cluster.cluster-xyz.us-east-2.rds.amazonaws.com".into(),
            port: 3306,
            user: "admin".into(),
            password: "p@ss/word".into(),
            dbname: "test_db".into(),
        }
    }

    #[test]
    fn bg_password_url_percent_encodes_userinfo() {
        let url = bg_conn_str_with_auth(TestDriver::SqlxMysql, &bg_target(), BgAuth::Password);
        assert!(url.contains("admin:p%40ss%2Fword@"), "{url}");
        assert!(
            url.contains("wrapper_plugins=initial_connection,failover,bg"),
            "{url}"
        );
        assert!(!url.contains("allows_cleartext_password"), "{url}");
    }

    /// The token travels in the password field, so MySQL needs cleartext auth over
    /// TLS, and the target's own password must not appear.
    #[test]
    fn bg_iam_mysql_url_requests_cleartext_over_tls_without_the_password() {
        let url = bg_conn_str_with_auth(
            TestDriver::SqlxMysql,
            &bg_target(),
            BgAuth::Iam {
                user: "jane_doe",
                region: "us-east-2",
            },
        );
        assert!(url.contains("jane_doe@"), "{url}");
        assert!(!url.contains("p%40ss"), "{url}");
        assert!(
            url.contains("ssl-mode=required&allows_cleartext_password=true"),
            "{url}"
        );
        assert!(
            url.contains("wrapper_plugins=initial_connection,failover,bg,iam"),
            "{url}"
        );
        assert!(url.contains("&iam_region=us-east-2"), "{url}");
    }

    /// Both credentials come from the secret, so no userinfo may appear; and unlike
    /// IAM the password is real, so cleartext auth must not be requested.
    #[test]
    fn bg_secrets_manager_url_omits_userinfo_and_cleartext() {
        let url = bg_conn_str_with_auth(
            TestDriver::SqlxMysql,
            &bg_target(),
            BgAuth::SecretsManager {
                secret_id: "my-secret",
                region: "us-east-2",
            },
        );
        assert_eq!(url.matches('@').count(), 0, "{url}");
        assert!(url.contains("ssl-mode=required"), "{url}");
        assert!(!url.contains("allows_cleartext_password"), "{url}");
        assert!(
            url.contains("wrapper_plugins=initial_connection,failover,bg,aws_secrets_manager"),
            "{url}"
        );
        assert!(
            url.contains("&secrets_manager_secret_id=my-secret"),
            "{url}"
        );
        assert!(url.contains("&secrets_manager_region=us-east-2"), "{url}");
    }

    #[test]
    fn bg_postgres_url_carries_the_plugin_list_and_tls() {
        let url = bg_conn_str_with_auth(TestDriver::TokioPostgres, &bg_target(), BgAuth::Password);
        assert!(url.starts_with("postgres://admin:p%40ss%2Fword@"), "{url}");
        assert!(url.contains("sslmode=require"), "{url}");
        assert!(!url.contains("ssl-mode"), "{url}");
    }

    // ===== Failover outcome classification =====
    //
    // `classify_sqlx_error` matches substrings of `FailoverError`'s `#[error]`
    // renderings, a coupling the compiler cannot enforce.

    use aws_advanced_rust_wrapper_core::Error;
    use aws_advanced_rust_wrapper_core::failover_error::FailoverError;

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
        sqlx::Error::Protocol(Error::Failover(failover).to_string())
    }

    #[test]
    fn classify_wrapper_error_maps_every_variant() {
        assert_eq!(
            classify_wrapper_error(&Error::Failover(success_error())),
            FailoverKind::Success
        );
        assert_eq!(
            classify_wrapper_error(&Error::Failover(transaction_unknown_error())),
            FailoverKind::TransactionStateUnknown
        );
        assert_eq!(
            classify_wrapper_error(&Error::Failover(failed_error())),
            FailoverKind::Failed
        );
    }

    #[test]
    fn classify_wrapper_error_treats_other_errors_as_not_failover() {
        let other = Error::Configuration("bad config".to_string());
        assert_eq!(classify_wrapper_error(&other), FailoverKind::NotFailover);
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
    /// "failover succeeded", so the order of the checks decides the answer.
    #[test]
    fn classify_sqlx_error_fallback_prefers_transaction_unknown_over_success() {
        let rendered = Error::Failover(transaction_unknown_error()).to_string();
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

    /// Unencoded, these reserved characters truncate the
    /// `cluster_instance_host_pattern` and topology resolves to the real endpoints.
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
        let extra = [("failover_mode", "strict_reader")];

        for driver in [TestDriver::SqlxPostgres, TestDriver::SqlxMysql] {
            let url = failover_conn_str(driver, &target, TEST_PATTERN, "failover", &extra);
            assert!(
                url.contains(
                    "cluster_instance_host_pattern=%3F.xyz.us-east-2.rds.amazonaws.com.proxied%3A8666"
                ),
                "{driver:?} did not percent-encode the pattern: {url}"
            );
            assert!(url.contains("wrapper_plugins=failover"), "{url}");
            assert!(url.contains("failover_mode=strict_reader"), "{url}");
        }

        assert!(
            failover_conn_str(
                TestDriver::SqlxPostgres,
                &target,
                TEST_PATTERN,
                "failover",
                &extra
            )
            .starts_with("postgres://")
        );
        assert!(
            failover_conn_str(
                TestDriver::SqlxMysql,
                &target,
                TEST_PATTERN,
                "failover",
                &extra
            )
            .starts_with("mysql://")
        );
    }

    /// The plugin code is whatever the caller asked for, on both forms. The GDB
    /// variant of the failover suite depends on this.
    #[test]
    fn failover_conn_str_uses_the_requested_plugin_code() {
        let target = failover_target();
        for driver in [
            TestDriver::TokioPostgres,
            TestDriver::SqlxPostgres,
            TestDriver::SqlxMysql,
        ] {
            let s = failover_conn_str(driver, &target, TEST_PATTERN, "gdb_failover", &[]);
            assert!(
                s.contains("wrapper_plugins=gdb_failover"),
                "{driver:?}: {s}"
            );
            assert!(!s.contains("wrapper_plugins=failover&"), "{driver:?}: {s}");
        }
    }

    /// The libpq `key=value` path does NOT percent-decode, so the pattern must
    /// pass through verbatim.
    #[test]
    fn failover_conn_str_passes_the_pattern_verbatim_on_the_libpq_path() {
        let conn_str = failover_conn_str(
            TestDriver::TokioPostgres,
            &failover_target(),
            TEST_PATTERN,
            "failover",
            &[("failover_timeout_ms", "1000")],
        );
        assert!(
            conn_str.contains(&format!("cluster_instance_host_pattern={TEST_PATTERN}")),
            "{conn_str}"
        );
        assert!(!conn_str.contains("%3F"), "{conn_str}");
        assert!(conn_str.contains("wrapper_plugins=failover"), "{conn_str}");
        assert!(conn_str.contains("failover_timeout_ms=1000"), "{conn_str}");
        assert!(conn_str.contains("sslmode=require"), "{conn_str}");
    }

    // ===== RDS-Proxy-shaped endpoint =====

    /// Pins both the hostname shape and its classification: the prefix must stay
    /// in sync with `RDS_PROXY_SHAPED_ALIAS_PREFIX` on the Java host side.
    #[test]
    fn rds_proxy_shaped_host_is_classified_as_a_proxy_endpoint() {
        use aws_advanced_rust_wrapper_core::rds_utils;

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

    // ===== Global database (two-region) =====

    /// A two-region payload. The secondary region's instance endpoint suffix
    /// deliberately differs from the primary's.
    fn aurora_global_pg_json() -> &'static str {
        r#"{
            "request": {
                "engine": "PG",
                "deployment": "AURORA_GLOBAL",
                "features": ["GLOBAL_DATABASE", "FAILOVER_SUPPORTED", "NETWORK_OUTAGES_ENABLED"],
                "numOfInstances": 2
            },
            "region": "us-east-2",
            "rdsDbName": "gdb-primary",
            "globalClusterIdentifier": "gdb-global",
            "globalClusterEndpoint": "gdb-global.global-abc.global.rds.amazonaws.com",
            "secondaryRegion": "us-west-2",
            "secondaryClusterIdentifier": "gdb-secondary",
            "databaseInfo": {
                "username": "test_user", "password": "secret", "defaultDbName": "test_db",
                "clusterEndpoint": "gdb-primary.cluster-xyz.us-east-2.rds.amazonaws.com",
                "clusterEndpointPort": 5432,
                "clusterReadOnlyEndpoint": "gdb-primary.cluster-ro-xyz.us-east-2.rds.amazonaws.com",
                "clusterReadOnlyEndpointPort": 5432,
                "instanceEndpointSuffix": "xyz.us-east-2.rds.amazonaws.com",
                "instanceEndpointPort": 5432,
                "instances": [
                    {"instanceId": "pri-1", "host": "pri-1.xyz.us-east-2.rds.amazonaws.com", "port": 5432},
                    {"instanceId": "pri-2", "host": "pri-2.xyz.us-east-2.rds.amazonaws.com", "port": 5432}
                ]
            },
            "proxyDatabaseInfo": {
                "username": "test_user", "password": "secret", "defaultDbName": "test_db",
                "clusterEndpoint": "gdb-primary.cluster-xyz.us-east-2.rds.amazonaws.com.proxied",
                "clusterEndpointPort": 8666,
                "clusterReadOnlyEndpoint": "gdb-primary.cluster-ro-xyz.us-east-2.rds.amazonaws.com.proxied",
                "clusterReadOnlyEndpointPort": 8666,
                "instanceEndpointSuffix": "xyz.us-east-2.rds.amazonaws.com.proxied",
                "instanceEndpointPort": 8666,
                "instances": [
                    {"instanceId": "pri-1", "host": "pri-1.xyz.us-east-2.rds.amazonaws.com.proxied", "port": 8000},
                    {"instanceId": "pri-2", "host": "pri-2.xyz.us-east-2.rds.amazonaws.com.proxied", "port": 8001}
                ],
                "controlPort": 8474
            },
            "secondaryDatabaseInfo": {
                "username": "test_user", "password": "secret", "defaultDbName": "test_db",
                "clusterEndpoint": "gdb-secondary.cluster-abc.us-west-2.rds.amazonaws.com",
                "clusterEndpointPort": 5432,
                "clusterReadOnlyEndpoint": "gdb-secondary.cluster-ro-abc.us-west-2.rds.amazonaws.com",
                "clusterReadOnlyEndpointPort": 5432,
                "instanceEndpointSuffix": "abc.us-west-2.rds.amazonaws.com",
                "instanceEndpointPort": 5432,
                "instances": [
                    {"instanceId": "sec-1", "host": "sec-1.abc.us-west-2.rds.amazonaws.com", "port": 5432},
                    {"instanceId": "sec-2", "host": "sec-2.abc.us-west-2.rds.amazonaws.com", "port": 5432}
                ]
            },
            "secondaryProxyDatabaseInfo": {
                "username": "test_user", "password": "secret", "defaultDbName": "test_db",
                "clusterEndpoint": "gdb-secondary.cluster-abc.us-west-2.rds.amazonaws.com.proxied",
                "clusterEndpointPort": 8666,
                "clusterReadOnlyEndpoint": "gdb-secondary.cluster-ro-abc.us-west-2.rds.amazonaws.com.proxied",
                "clusterReadOnlyEndpointPort": 8666,
                "instanceEndpointSuffix": "abc.us-west-2.rds.amazonaws.com.proxied",
                "instanceEndpointPort": 8666,
                "instances": [
                    {"instanceId": "sec-1", "host": "sec-1.abc.us-west-2.rds.amazonaws.com.proxied", "port": 8002},
                    {"instanceId": "sec-2", "host": "sec-2.abc.us-west-2.rds.amazonaws.com.proxied", "port": 8003}
                ],
                "controlPort": 8474
            }
        }"#
    }

    fn global_info() -> TestEnvironmentInfo {
        serde_json::from_str(aurora_global_pg_json()).unwrap()
    }

    #[test]
    fn deserializes_the_global_database_contract() {
        let info = global_info();
        assert_eq!(
            info.request.deployment,
            DatabaseEngineDeployment::AuroraGlobal
        );
        assert!(info.has_feature(TestEnvironmentFeatures::GlobalDatabase));
        assert_eq!(info.secondary_region.as_deref(), Some("us-west-2"));
        assert_eq!(
            info.global_cluster_identifier.as_deref(),
            Some("gdb-global")
        );
        assert_eq!(
            info.secondary_cluster_identifier.as_deref(),
            Some("gdb-secondary")
        );
        let secondary = info.secondary_database_info.as_ref().unwrap();
        assert_eq!(
            secondary.instance_endpoint_suffix.as_deref(),
            Some("abc.us-west-2.rds.amazonaws.com")
        );
        assert_eq!(secondary.instances.len(), 2);
    }

    /// The single-region payloads must keep deserializing with every global
    /// field absent, or adding them would break the existing suite.
    #[test]
    fn a_single_region_payload_has_no_global_fields() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_pg_json()).unwrap();
        assert!(info.secondary_region.is_none());
        assert!(info.secondary_database_info.is_none());
        assert!(info.secondary_proxy_database_info.is_none());
        assert!(info.global_cluster_identifier.is_none());
    }

    #[test]
    fn host_patterns_carry_one_template_per_region() {
        let info = global_info();
        assert_eq!(
            global_instance_host_patterns(&info).unwrap(),
            "[us-east-2]?.xyz.us-east-2.rds.amazonaws.com:5432,\
             [us-west-2]?.abc.us-west-2.rds.amazonaws.com:5432"
        );
    }

    /// The proxied templates take each region's per-instance Toxiproxy port, not
    /// the shared `instanceEndpointPort`.
    #[test]
    fn proxied_host_patterns_use_the_per_instance_proxy_port() {
        let info = global_info();
        assert_eq!(
            global_proxy_instance_host_patterns(&info).unwrap(),
            "[us-east-2]?.xyz.us-east-2.rds.amazonaws.com.proxied:8000,\
             [us-west-2]?.abc.us-west-2.rds.amazonaws.com.proxied:8002"
        );
    }

    #[test]
    fn host_patterns_are_an_error_without_a_secondary_region() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_pg_json()).unwrap();
        assert!(global_instance_host_patterns(&info).is_err());
    }

    #[test]
    fn the_global_guard_accepts_a_two_region_environment() {
        assert_eq!(
            require_global_database(&global_info()),
            GuardOutcome::Proceed
        );
    }

    #[test]
    fn the_global_guard_skips_a_single_region_environment() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_pg_json()).unwrap();
        assert!(matches!(
            require_global_database(&info),
            GuardOutcome::Skip(_)
        ));
    }

    /// An environment that claims to be global but published no secondary
    /// topology must skip rather than proceed.
    #[test]
    fn the_global_guard_skips_a_global_deployment_with_no_secondary_topology() {
        let mut info = global_info();
        info.secondary_database_info = None;
        assert!(matches!(
            require_global_database(&info),
            GuardOutcome::Skip(_)
        ));
    }

    #[test]
    fn gdb_region_names_resolve_per_side() {
        let info = global_info();
        assert_eq!(
            gdb_region_name(&info, GdbRegion::Primary).unwrap(),
            "us-east-2"
        );
        assert_eq!(
            gdb_region_name(&info, GdbRegion::Secondary).unwrap(),
            "us-west-2"
        );
        assert_eq!(GdbRegion::Primary.other(), GdbRegion::Secondary);
        assert_eq!(GdbRegion::Secondary.other(), GdbRegion::Primary);
    }

    #[test]
    fn gdb_targets_resolve_by_instance_id_in_either_region() {
        let info = global_info();

        let primary = Target::from_gdb_instance(&info, GdbRegion::Primary, "pri-2", false).unwrap();
        assert_eq!(primary.host, "pri-2.xyz.us-east-2.rds.amazonaws.com");
        assert_eq!(primary.port, 5432);

        let secondary =
            Target::from_gdb_instance(&info, GdbRegion::Secondary, "sec-1", true).unwrap();
        assert_eq!(
            secondary.host,
            "sec-1.abc.us-west-2.rds.amazonaws.com.proxied"
        );
        assert_eq!(secondary.port, 8002);
    }

    /// Looking a primary-region instance up in the secondary region must fail
    /// rather than silently fall back to an index.
    #[test]
    fn a_gdb_target_in_the_wrong_region_is_an_error() {
        let info = global_info();
        assert!(Target::from_gdb_instance(&info, GdbRegion::Secondary, "pri-1", false).is_err());
    }

    #[test]
    fn gdb_cluster_endpoint_targets_resolve_per_region() {
        let info = global_info();

        let reader = Target::from_gdb_reader_endpoint(&info, GdbRegion::Secondary, false).unwrap();
        assert_eq!(
            reader.host,
            "gdb-secondary.cluster-ro-abc.us-west-2.rds.amazonaws.com"
        );

        let writer = Target::from_gdb_writer_endpoint(&info, GdbRegion::Primary, true).unwrap();
        assert_eq!(
            writer.host,
            "gdb-primary.cluster-xyz.us-east-2.rds.amazonaws.com.proxied"
        );
        assert_eq!(writer.port, 8666);
    }

    fn gdb_target() -> Target {
        Target::from_gdb_instance(&global_info(), GdbRegion::Primary, "pri-1", false).unwrap()
    }

    /// Every connection must get its own cluster id: a shared one means a shared
    /// topology monitor, which ignores injected settings once it exists.
    #[test]
    fn every_gdb_conn_str_carries_a_fresh_cluster_id() {
        let target = gdb_target();
        let first = gdb_conn_str(
            TestDriver::SqlxPostgres,
            &target,
            DatabaseEngine::Pg,
            Some("[us-east-2]?.a:5432"),
            "",
            &[],
        );
        let second = gdb_conn_str(
            TestDriver::SqlxPostgres,
            &target,
            DatabaseEngine::Pg,
            Some("[us-east-2]?.a:5432"),
            "",
            &[],
        );
        assert!(first.contains("cluster_id=gdb-"), "{first}");
        assert!(second.contains("cluster_id=gdb-"), "{second}");
        assert_ne!(first, second, "two connections must not share a cluster id");
    }

    #[test]
    fn gdb_conn_str_sets_the_topology_readiness_wait_for_every_driver() {
        let target = gdb_target();
        for driver in [
            TestDriver::SqlxPostgres,
            TestDriver::SqlxMysql,
            TestDriver::TokioPostgres,
        ] {
            let s = gdb_conn_str(
                driver,
                &target,
                DatabaseEngine::Pg,
                Some("[us-east-2]?.a:5432"),
                "initial_connection,failover",
                &[],
            );
            assert!(
                s.contains("wait_for_initial_topology_ms=10000"),
                "{driver:?}: {s}"
            );
            assert!(s.contains("cluster_id=gdb-"), "{driver:?}: {s}");
        }
    }

    /// Omitting the patterns must omit the key entirely rather than send an
    /// empty value; the provider distinguishes absent from malformed.
    #[test]
    fn gdb_conn_str_omits_the_patterns_key_when_not_supplied() {
        let s = gdb_conn_str(
            TestDriver::SqlxPostgres,
            &gdb_target(),
            DatabaseEngine::Pg,
            None,
            "",
            &[],
        );
        assert!(!s.contains("global_cluster_instance_host_patterns"), "{s}");
    }

    /// On the libpq path an empty plugin list must be quoted, not sent bare.
    ///
    /// That parser reads the next token as the value, so `wrapper_plugins= ` takes
    /// `wrapper_dialect=...` as its value. Dropping the key is not equivalent:
    /// absent selects `DEFAULT_PLUGINS`, empty selects none.
    #[test]
    fn gdb_conn_str_quotes_an_empty_plugin_list_on_the_libpq_path() {
        let libpq = gdb_conn_str(
            TestDriver::TokioPostgres,
            &gdb_target(),
            DatabaseEngine::Pg,
            None,
            "",
            &[],
        );
        assert!(libpq.contains("wrapper_plugins=''"), "{libpq}");
        assert!(
            libpq.contains("wrapper_dialect=global_aurora_pg"),
            "{libpq}"
        );

        // A non-empty list needs no quoting and reaches the driver verbatim.
        let with_plugins = gdb_conn_str(
            TestDriver::TokioPostgres,
            &gdb_target(),
            DatabaseEngine::Pg,
            None,
            "gdb_failover",
            &[],
        );
        assert!(
            with_plugins.contains("wrapper_plugins=gdb_failover"),
            "{with_plugins}"
        );
    }

    // ===== GDB failover mode table =====

    /// Compare a permitted-landing set without requiring an ordering, so a
    /// harmless reordering does not look like a behaviour change.
    fn assert_allows(
        mode: GdbFailoverMode,
        home: GdbRegion,
        writer: GdbRegion,
        expected: &[(GdbRegion, aurora_util::InstanceRole)],
    ) {
        let actual = mode.allowed(home, writer);
        assert_eq!(
            actual.len(),
            expected.len(),
            "{:?} (home={home:?}, writer={writer:?}) allowed {actual:?}, expected {expected:?}",
            mode
        );
        for pair in expected {
            assert!(
                actual.contains(pair),
                "{:?} (home={home:?}, writer={writer:?}) should permit {pair:?}, allowed {actual:?}",
                mode
            );
        }
    }

    /// The out-of-home state: home is the primary region and the writer sits in
    /// the secondary, where a switchover away from home leaves it.
    #[test]
    fn mode_table_out_of_home_writer() {
        use GdbFailoverMode::*;
        use GdbRegion::{Primary, Secondary};
        use aurora_util::InstanceRole::{Reader, Writer};
        let (home, writer) = (Primary, Secondary);

        assert_allows(StrictWriter, home, writer, &[(Secondary, Writer)]);
        assert_allows(StrictHomeReader, home, writer, &[(Primary, Reader)]);
        assert_allows(StrictOutOfHomeReader, home, writer, &[(Secondary, Reader)]);
        assert_allows(
            StrictAnyReader,
            home,
            writer,
            &[(Primary, Reader), (Secondary, Reader)],
        );
        assert_allows(
            HomeReaderOrWriter,
            home,
            writer,
            &[(Secondary, Writer), (Primary, Reader)],
        );
        assert_allows(
            OutOfHomeReaderOrWriter,
            home,
            writer,
            &[(Secondary, Writer), (Secondary, Reader)],
        );
        assert_allows(
            AnyReaderOrWriter,
            home,
            writer,
            &[
                (Primary, Writer),
                (Primary, Reader),
                (Secondary, Writer),
                (Secondary, Reader),
            ],
        );
    }

    /// The in-home state: home is the primary region and it holds the writer,
    /// which is where a failback returns things to.
    #[test]
    fn mode_table_in_home_writer() {
        use GdbFailoverMode::*;
        use GdbRegion::{Primary, Secondary};
        use aurora_util::InstanceRole::{Reader, Writer};
        let (home, writer) = (Primary, Primary);

        assert_allows(StrictWriter, home, writer, &[(Primary, Writer)]);
        assert_allows(StrictHomeReader, home, writer, &[(Primary, Reader)]);
        assert_allows(StrictOutOfHomeReader, home, writer, &[(Secondary, Reader)]);
        assert_allows(
            StrictAnyReader,
            home,
            writer,
            &[(Primary, Reader), (Secondary, Reader)],
        );
        assert_allows(
            HomeReaderOrWriter,
            home,
            writer,
            &[(Primary, Writer), (Primary, Reader)],
        );
        assert_allows(
            OutOfHomeReaderOrWriter,
            home,
            writer,
            &[(Primary, Writer), (Secondary, Reader)],
        );
    }

    /// Home in the secondary region: `home` must drive the home/out-of-home
    /// split, not the region's name.
    #[test]
    fn mode_table_follows_home_not_the_region_name() {
        use GdbFailoverMode::*;
        use GdbRegion::{Primary, Secondary};
        use aurora_util::InstanceRole::Reader;
        let (home, writer) = (Secondary, Primary);

        assert_allows(StrictHomeReader, home, writer, &[(Secondary, Reader)]);
        assert_allows(StrictOutOfHomeReader, home, writer, &[(Primary, Reader)]);
    }

    /// No mode may permit a landing in a region it was not asked about, and no
    /// strict reader mode may ever permit the writer.
    #[test]
    fn strict_reader_modes_never_permit_the_writer() {
        use GdbFailoverMode::*;
        use aurora_util::InstanceRole::Writer;
        for home in GdbRegion::ALL {
            for writer in GdbRegion::ALL {
                for mode in [StrictHomeReader, StrictOutOfHomeReader, StrictAnyReader] {
                    let allowed = mode.allowed(home, writer);
                    assert!(
                        !allowed.iter().any(|(_, role)| *role == Writer),
                        "{mode:?} (home={home:?}, writer={writer:?}) permits a writer: {allowed:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn mode_property_values_are_kebab_case() {
        use GdbFailoverMode::*;
        assert_eq!(StrictWriter.as_str(), "strict_writer");
        assert_eq!(StrictHomeReader.as_str(), "strict_home_reader");
        assert_eq!(StrictOutOfHomeReader.as_str(), "strict_out_of_home_reader");
        assert_eq!(StrictAnyReader.as_str(), "strict_any_reader");
        assert_eq!(HomeReaderOrWriter.as_str(), "home_reader_or_writer");
        assert_eq!(
            OutOfHomeReaderOrWriter.as_str(),
            "out_of_home_reader_or_writer"
        );
        assert_eq!(AnyReaderOrWriter.as_str(), "any_reader_or_writer");

        let spellings: std::collections::HashSet<&str> =
            GdbFailoverMode::ALL.iter().map(|m| m.as_str()).collect();
        assert_eq!(spellings.len(), 7, "every mode needs a distinct value");
    }
}
