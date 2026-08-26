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
//!
//! This mirrors the sibling wrappers' `test_utils` (Go) / `Container/Utils`
//! (.NET) harness code.

use std::io::BufReader;

use rustls::{ClientConfig, RootCertStore};
use serde::Deserialize;

pub mod toxiproxy;

// ===== Host <-> container contract (TEST_ENV_INFO_JSON) =====
//
// These structs deserialize the JSON the Java host emits. The host serializes
// with Jackson, whose getters produce camelCase keys, so every struct uses
// `#[serde(rename_all = "camelCase")]`. Unknown fields are ignored by default,
// so we only model the subset the tests need (the host sends many more fields:
// AWS creds, telemetry, region, etc.).
//
// Field names verified against the Java host model classes
// (`test/integration/host/src/test/java/integration/host/Test*.java`) and
// cross-checked against the Go container's structs.

/// Top-level environment info passed from the host.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestEnvironmentInfo {
    /// The request that produced this environment (engine, deployment, features).
    pub request: TestEnvironmentRequest,
    /// Primary (non-proxied) database connection info.
    pub database_info: TestDatabaseInfo,
    /// Toxiproxy-fronted connection info. Present only when the
    /// `NETWORK_OUTAGES_ENABLED` feature is set; `None` otherwise.
    #[serde(default)]
    pub proxy_database_info: Option<TestProxyDatabaseInfo>,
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
    SkipMysqlDriverTests,
    SkipPgDriverTests,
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
    /// Per-instance endpoints (writer first after topology resolution).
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
    /// Resolve the endpoint to connect to based on the deployment type, matching
    /// the reference wrappers' deployment-aware resolver:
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
}

// ===== TLS =====

/// Build a rustls `ClientConfig` trusting the RDS CA bundle. Used by the
/// tokio-postgres path (sqlx handles TLS via the connection URL).
pub fn rustls_config() -> Result<ClientConfig, BoxError> {
    let mut root_store = RootCertStore::empty();
    let pem = std::fs::read(RDS_CA_BUNDLE)?;
    let mut reader = BufReader::new(pem.as_slice());
    for cert in rustls_pemfile::certs(&mut reader) {
        let _ = root_store.add(cert?);
    }
    Ok(ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth())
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

// ===== Instance-id SQL (Go-style connectivity assertion) =====

/// SQL that returns the identifier of the instance the connection landed on.
/// Ported from the reference wrappers' `GetInstanceIdSql`. Running this proves a
/// real database node was reached (stronger than `SELECT 1`).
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
        // RDS_MULTI_AZ_INSTANCE has a single instance; no instance-id query in
        // the reference wrappers. Callers fall back to a plain connectivity check.
        _ => None,
    }
}

// ===== Feature guards (skip/require), mirroring the sibling wrappers =====

/// Outcome of a feature guard: either proceed, or skip with a reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuardOutcome {
    Proceed,
    Skip(String),
}

impl GuardOutcome {
    /// True if the test should be skipped.
    pub fn should_skip(&self) -> bool {
        matches!(self, GuardOutcome::Skip(_))
    }
}

/// Require a feature to be present; returns `Skip` (with a reason) if absent.
/// Mirrors Go's `RequireTestEnvironmentFeatures` / .NET's `Assert.Skip` guard.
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

/// Skip if a feature is present. Mirrors Go's `SkipForTestEnvironmentFeatures`.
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
                "instanceEndpointSuffix": "xyz.us-east-2.rds.amazonaws.com",
                "instanceEndpointPort": 5432,
                "instances": [
                    {"instanceId": "instance-1", "host": "instance-1.xyz.us-east-2.rds.amazonaws.com", "port": 8000}
                ],
                "controlPort": 8474
            },
            "awsAccessKeyId": "ignored-unknown-field",
            "region": "us-east-2"
        }"#
    }

    #[test]
    fn deserializes_host_json_contract() {
        let info: TestEnvironmentInfo = serde_json::from_str(aurora_pg_json()).unwrap();
        assert_eq!(info.request.engine, DatabaseEngine::Pg);
        assert_eq!(info.request.deployment, DatabaseEngineDeployment::Aurora);
        assert_eq!(info.request.num_of_instances, 1);
        assert!(info.has_feature(TestEnvironmentFeatures::NetworkOutagesEnabled));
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
        assert_eq!(info.database_info.cluster_endpoint_port, 0);
        assert_eq!(info.database_info.instances.len(), 1);
        assert_eq!(
            info.database_info.instances[0].instance_id,
            "rds-instance-1"
        );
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
        assert!(require_feature(&info, TestEnvironmentFeatures::Iam).should_skip());
        assert!(
            skip_for_feature(&info, TestEnvironmentFeatures::NetworkOutagesEnabled).should_skip()
        );
    }
}
