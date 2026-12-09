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

//! RDS Multi-AZ DB cluster dialect and topology integration tests.
//!
//! Connects through the wrapper with no plugins and inspects what the plugin
//! service resolved for the connection:
//! - The dialect is upgraded to the Multi-AZ cluster dialect for the engine and
//!   confirmed against the live connection, from both the cluster (writer)
//!   endpoint and the reader cluster endpoint.
//! - The topology lists every cluster instance by its instance endpoint and marks
//!   exactly one writer, the one the RDS API reports. This is checked from a
//!   writer connection, where the writer-id query returns no row and the writer
//!   is the connected instance itself, and from a reader connection, where the
//!   writer-id query names the replication source.
//!
//! Gating: requires `TEST_ENV_INFO_JSON` and an `RDS_MULTI_AZ_CLUSTER` deployment.
//! Each test runs once per driver the cell enables.

mod common;

use std::collections::HashSet;

use aws_advanced_rust_wrapper_core::database_dialect::dialect::DatabaseDialectType;
use aws_advanced_rust_wrapper_core::{HostRole, HostSpec};
use aws_advanced_rust_wrapper_sqlx_mysql::AwsMySqlConnection;
use aws_advanced_rust_wrapper_sqlx_postgres::AwsPgConnection;
use aws_rust_integration_tests::aurora_util::AuroraTestUtility;
use aws_rust_integration_tests::{
    DatabaseEngine, DatabaseEngineDeployment, Target, TestDriver, TestEnvironmentInfo,
    allowed_drivers, require_deployment_any, rustls_config, sqlx_mysql_url, sqlx_pg_url,
};
use tokio_postgres_rustls::MakeRustlsConnect;

/// Number of instances in an RDS Multi-AZ DB cluster.
const MULTI_AZ_CLUSTER_SIZE: usize = 3;

/// What the plugin service resolved for one connection.
struct Resolved {
    dialect: DatabaseDialectType,
    dialect_confirmed: bool,
    hosts: Vec<HostSpec>,
}

/// The drivers to exercise, or an empty list when the deployment is not a
/// Multi-AZ DB cluster.
fn multi_az_drivers(info: &TestEnvironmentInfo) -> Vec<TestDriver> {
    if require_deployment_any(info, &[DatabaseEngineDeployment::RdsMultiAzCluster]).skip_logged() {
        return Vec::new();
    }
    let drivers = allowed_drivers(info);
    if drivers.is_empty() {
        eprintln!("[skip] no driver enabled for this environment");
    }
    drivers
}

/// Whether `dialect` is the Multi-AZ cluster dialect for `engine`.
fn is_multi_az_dialect(engine: DatabaseEngine, dialect: DatabaseDialectType) -> bool {
    match engine {
        DatabaseEngine::Pg => matches!(dialect, DatabaseDialectType::MultiAzClusterPg(_)),
        DatabaseEngine::Mysql => matches!(dialect, DatabaseDialectType::MultiAzClusterMysql(_)),
    }
}

/// Connect to `target` with `driver` and no plugins, and capture the dialect and
/// topology the wrapper resolved.
async fn resolve(driver: TestDriver, target: &Target) -> Resolved {
    match driver {
        TestDriver::TokioPostgres => {
            let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
            let app = aws_advanced_rust_wrapper_tokio_postgres::App::new();
            let client =
                aws_advanced_rust_wrapper_tokio_postgres::connect(&app, &sqlx_pg_url(target), tls)
                    .await
                    .unwrap_or_else(|e| panic!("tokio-postgres connect to {}: {e}", target.host));
            let service = client.container().plugin_service();
            Resolved {
                dialect: service.dialect().dialect_type(),
                dialect_confirmed: service.is_dialect_confirmed(),
                hosts: service.all_hosts(),
            }
        }
        TestDriver::SqlxPostgres => {
            let app = aws_advanced_rust_wrapper_sqlx_postgres::App::new();
            let conn = AwsPgConnection::connect(&app, &sqlx_pg_url(target))
                .await
                .unwrap_or_else(|e| panic!("sqlx-postgres connect to {}: {e}", target.host));
            let service = conn.container().plugin_service();
            Resolved {
                dialect: service.dialect().dialect_type(),
                dialect_confirmed: service.is_dialect_confirmed(),
                hosts: service.all_hosts(),
            }
        }
        TestDriver::SqlxMysql => {
            let app = aws_advanced_rust_wrapper_sqlx_mysql::App::new();
            let conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(target))
                .await
                .unwrap_or_else(|e| panic!("sqlx-mysql connect to {}: {e}", target.host));
            let service = conn.container().plugin_service();
            Resolved {
                dialect: service.dialect().dialect_type(),
                dialect_confirmed: service.is_dialect_confirmed(),
                hosts: service.all_hosts(),
            }
        }
    }
}

/// A target pointing at the instance endpoint of `instance_id`.
fn instance_target(info: &TestEnvironmentInfo, instance_id: &str) -> Target {
    let index = info
        .database_info
        .instances
        .iter()
        .position(|i| i.instance_id.eq_ignore_ascii_case(instance_id))
        .unwrap_or_else(|| panic!("instance '{instance_id}' not in database info"));
    Target::from_instance(info, index).expect("instance target")
}

fn host_for_instance_id(info: &TestEnvironmentInfo, instance_id: &str) -> String {
    info.database_info
        .instances
        .iter()
        .find(|i| i.instance_id.eq_ignore_ascii_case(instance_id))
        .unwrap_or_else(|| panic!("instance '{instance_id}' not in database info"))
        .host
        .to_ascii_lowercase()
}

/// Assert the topology lists every instance once and marks `writer_id` as the
/// only writer.
fn assert_topology(info: &TestEnvironmentInfo, resolved: &Resolved, writer_id: &str, from: &str) {
    let discovered: Vec<String> = resolved
        .hosts
        .iter()
        .map(|h| h.host.to_ascii_lowercase())
        .collect();
    let expected: HashSet<String> = info
        .database_info
        .instances
        .iter()
        .map(|i| i.host.to_ascii_lowercase())
        .collect();

    assert_eq!(
        discovered.len(),
        MULTI_AZ_CLUSTER_SIZE,
        "topology from {from} should list {MULTI_AZ_CLUSTER_SIZE} instances, got {discovered:?}"
    );
    assert_eq!(
        discovered.iter().cloned().collect::<HashSet<_>>(),
        expected,
        "topology from {from} should list every cluster instance endpoint"
    );

    let writers: Vec<&String> = resolved
        .hosts
        .iter()
        .zip(&discovered)
        .filter(|(h, _)| h.role == HostRole::Writer)
        .map(|(_, host)| host)
        .collect();
    let expected_writer = host_for_instance_id(info, writer_id);
    assert_eq!(
        writers,
        vec![&expected_writer],
        "topology from {from} should mark exactly the RDS-reported writer '{writer_id}'"
    );
}

async fn rds_util(info: &TestEnvironmentInfo) -> AuroraTestUtility {
    let util = AuroraTestUtility::new(info)
        .await
        .expect("build the RDS test utility");
    util.wait_until_cluster_available().await;
    util
}

// ─── Dialect ─────────────────────────────────────────────────────────────────

/// The cluster (writer) endpoint resolves to the Multi-AZ cluster dialect.
#[tokio::test]
async fn cluster_endpoint_resolves_multi_az_cluster_dialect() {
    let info = common::env_info();
    let drivers = multi_az_drivers(&info);
    if drivers.is_empty() {
        return;
    }
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    for driver in drivers {
        let resolved = resolve(driver, &target).await;
        assert!(
            is_multi_az_dialect(info.request.engine, resolved.dialect),
            "{driver:?}: cluster endpoint should resolve the Multi-AZ cluster dialect, got {:?}",
            resolved.dialect
        );
        assert!(
            resolved.dialect_confirmed,
            "{driver:?}: dialect should be confirmed against the live connection"
        );
    }
}

/// The reader cluster endpoint resolves to the Multi-AZ cluster dialect as well,
/// so detection does not depend on landing on the writer.
#[tokio::test]
async fn reader_endpoint_resolves_multi_az_cluster_dialect() {
    let info = common::env_info();
    let drivers = multi_az_drivers(&info);
    if drivers.is_empty() {
        return;
    }
    let target = Target::from_reader_endpoint(&info).expect("reader cluster endpoint target");
    for driver in drivers {
        let resolved = resolve(driver, &target).await;
        assert!(
            is_multi_az_dialect(info.request.engine, resolved.dialect),
            "{driver:?}: reader endpoint should resolve the Multi-AZ cluster dialect, got {:?}",
            resolved.dialect
        );
        assert!(
            resolved.dialect_confirmed,
            "{driver:?}: dialect should be confirmed against the live connection"
        );
    }
}

// ─── Topology ────────────────────────────────────────────────────────────────

/// From a writer connection, the topology lists all instances and marks the
/// connected writer.
#[tokio::test]
async fn topology_from_writer_marks_the_writer() {
    let info = common::env_info();
    let drivers = multi_az_drivers(&info);
    if drivers.is_empty() {
        return;
    }
    let util = rds_util(&info).await;
    let writer_id = util.writer_instance_id().await.expect("writer instance id");
    let target = instance_target(&info, &writer_id);
    for driver in drivers {
        let resolved = resolve(driver, &target).await;
        assert_topology(
            &info,
            &resolved,
            &writer_id,
            &format!("{driver:?} on the writer"),
        );
    }
}

/// From a reader connection, the topology lists all instances and marks the
/// replication source as the writer.
#[tokio::test]
async fn topology_from_reader_marks_the_writer() {
    let info = common::env_info();
    let drivers = multi_az_drivers(&info);
    if drivers.is_empty() {
        return;
    }
    let util = rds_util(&info).await;
    let writer_id = util.writer_instance_id().await.expect("writer instance id");
    let reader_id = util
        .random_reader_instance_id()
        .await
        .expect("reader instance id");
    let target = instance_target(&info, &reader_id);
    for driver in drivers {
        let resolved = resolve(driver, &target).await;
        assert_topology(
            &info,
            &resolved,
            &writer_id,
            &format!("{driver:?} on reader '{reader_id}'"),
        );
    }
}

/// Through the cluster endpoint, the discovered writer agrees with the RDS API.
#[tokio::test]
async fn topology_from_cluster_endpoint_marks_the_writer() {
    let info = common::env_info();
    let drivers = multi_az_drivers(&info);
    if drivers.is_empty() {
        return;
    }
    let util = rds_util(&info).await;
    let writer_id = util.writer_instance_id().await.expect("writer instance id");
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    for driver in drivers {
        let resolved = resolve(driver, &target).await;
        assert_topology(
            &info,
            &resolved,
            &writer_id,
            &format!("{driver:?} on the cluster endpoint"),
        );
    }
}
