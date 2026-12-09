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

//! Initial connection strategy plugin integration tests (MySQL, Aurora and
//! Multi-AZ DB cluster).
//!
//! Exercises the plugin end to end against a provisioned Aurora MySQL or
//! Multi-AZ DB cluster
//! through `aws-advanced-rust-wrapper-sqlx-mysql` with `wrapper_plugins=initial_connection`, asserting
//! both where the connection lands and which host the wrapper registered it
//! against. The registered host is the instance endpoint when the plugin
//! substituted, and the URL endpoint when it did not.
//!
//! Covered:
//! - Writer cluster endpoint substitutes the writer instance endpoint once the
//!   topology names the writer.
//! - Writer cluster endpoint is kept on a cold start, while the writer is still
//!   unknown, and the connection is verified to be on the writer.
//! - Reader cluster endpoint substitutes a reader instance endpoint.
//! - `round_robin` spreads reader connections across more than one reader.
//! - `endpoint_substitution_role=none` keeps the cluster endpoint.
//! - An instance endpoint is never substituted.
//!
//! Every substitution case sets `wait_for_initial_topology_ms`, so a reader cluster
//! endpoint substitutes even when the topology cache is still empty. A writer
//! cluster endpoint is only substituted once the topology shows its writer is in
//! the same region, so the writer cases first warm the topology cache through a
//! connection on the same `App`.
//!
//! Gating: these require `TEST_ENV_INFO_JSON` (host-driven; `common::env_info`
//! hard-fails without it) and self-gate to MySQL on Aurora or a Multi-AZ DB
//! cluster. Cases needing readers
//! soft-skip when the environment does not provide them.

mod common;

use std::collections::HashSet;

use aws_advanced_rust_wrapper_core::HostSpec;
use aws_advanced_rust_wrapper_sqlx_mysql::{App, AwsMySqlConnection};
use aws_rust_integration_tests::aurora_util::AuroraTestUtility;
use aws_rust_integration_tests::{
    DatabaseEngine, DatabaseEngineDeployment, Target, TestEnvironmentInfo, WrapperOpts,
    require_deployment_any, sqlx_mysql_url_with_opts,
};
use sqlx::Row;

const PLUGIN: &str = "initial_connection";

/// Long enough for the topology monitor's first fetch on a freshly opened cluster.
const TOPOLOGY_WAIT_MS: &str = "10000";

/// Instance id and read-only flag of the instance the connection is on.
fn landing_sql(deployment: DatabaseEngineDeployment) -> &'static str {
    match deployment {
        DatabaseEngineDeployment::RdsMultiAzCluster => {
            "SELECT SUBSTRING_INDEX(endpoint, '.', 1), @@read_only \
             FROM mysql.rds_topology WHERE id = @@server_id"
        }
        _ => "SELECT @@aurora_server_id, @@innodb_read_only",
    }
}

/// Where a connection landed.
struct Landing {
    /// Instance id reported by the database.
    instance_id: String,
    /// Whether the instance is a reader.
    is_reader: bool,
    /// Host the wrapper registered the connection against.
    connected_host: String,
}

/// Gate to MySQL on a deployment with cluster endpoints (Aurora or a Multi-AZ DB
/// cluster); soft-skip otherwise. The plugin's substitution applies to cluster
/// endpoints, which a Multi-AZ DB instance does not have.
fn require_cluster_mysql(info: &TestEnvironmentInfo) -> bool {
    if info.request.engine != DatabaseEngine::Mysql {
        eprintln!("[skip] engine {:?} is not MySQL", info.request.engine);
        return false;
    }
    !require_deployment_any(
        info,
        &[
            DatabaseEngineDeployment::Aurora,
            DatabaseEngineDeployment::RdsMultiAzCluster,
        ],
    )
    .skip_logged()
}

/// Plugin options that substitute on the very first connection.
fn substituting_opts() -> WrapperOpts {
    WrapperOpts::with_plugins(PLUGIN).prop("wait_for_initial_topology_ms", TOPOLOGY_WAIT_MS)
}

/// Whether the measured connection starts with an empty topology cache.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Topology {
    /// A fresh `App`, so the topology is unknown on the measured connection.
    Cold,
    /// A connection is opened and closed on the same `App` first, so the topology
    /// cache is populated before the measured connection.
    Warm,
}

async fn landing(
    info: &TestEnvironmentInfo,
    target: &Target,
    opts: &WrapperOpts,
    topology: Topology,
) -> Landing {
    let app = App::new();
    let url = sqlx_mysql_url_with_opts(target, opts);
    if topology == Topology::Warm {
        drop(
            AwsMySqlConnection::connect(&app, &url)
                .await
                .expect("sqlx-mysql warm-up connect through the wrapper"),
        );
    }
    let mut conn = AwsMySqlConnection::connect(&app, &url)
        .await
        .expect("sqlx-mysql connect through the wrapper");
    let row = sqlx::query(landing_sql(info.request.deployment))
        .fetch_one(&mut conn)
        .await
        .expect("landing query");
    // The read-only flag decodes as an integer (0 or 1).
    let read_only: i64 = row.get(1);
    Landing {
        instance_id: row.get(0),
        is_reader: read_only != 0,
        connected_host: connected_host(conn.container().plugin_service().current_host()),
    }
}

fn connected_host(host: Option<HostSpec>) -> String {
    host.expect("the wrapper registers a current host after connecting")
        .host
        .to_ascii_lowercase()
}

/// The current writer's instance id, resolved live from the cluster.
///
/// Which cluster member is the writer is not fixed (it is elected and can move),
/// so the provisioning order in `database_info` cannot be trusted. On Aurora,
/// connect to the cluster (writer) endpoint, which routes to the writer, and read
/// its instance id. On a Multi-AZ DB cluster, ask the RDS API.
async fn writer_instance_id(info: &TestEnvironmentInfo) -> String {
    if info.request.deployment == DatabaseEngineDeployment::RdsMultiAzCluster {
        return AuroraTestUtility::new(info)
            .await
            .expect("build the RDS test utility")
            .writer_instance_id()
            .await
            .expect("writer instance id from the RDS API");
    }
    let target = Target::from_env_info(info).expect("cluster endpoint target");
    let app = App::new();
    let mut conn =
        AwsMySqlConnection::connect(&app, &sqlx_mysql_url_with_opts(&target, &no_plugins()))
            .await
            .expect("connect to resolve the writer id");
    let row = sqlx::query("SELECT @@aurora_server_id")
        .fetch_one(&mut conn)
        .await
        .expect("writer-id query");
    row.get(0)
}

/// Options with no wrapper plugins - a direct connection for probing topology.
fn no_plugins() -> WrapperOpts {
    WrapperOpts::with_plugins("")
}

/// The writer's instance endpoint, matched to the live writer id.
fn host_for_instance_id(info: &TestEnvironmentInfo, instance_id: &str) -> String {
    info.database_info
        .instances
        .iter()
        .find(|i| i.instance_id.eq_ignore_ascii_case(instance_id))
        .unwrap_or_else(|| panic!("instance '{instance_id}' not in database info"))
        .host
        .to_ascii_lowercase()
}

/// The readers' instance endpoints: every instance that is not the writer.
fn reader_instance_hosts(info: &TestEnvironmentInfo, writer_id: &str) -> HashSet<String> {
    info.database_info
        .instances
        .iter()
        .filter(|i| !i.instance_id.eq_ignore_ascii_case(writer_id))
        .map(|instance| instance.host.to_ascii_lowercase())
        .collect()
}

/// The reader cluster endpoint, or `None` with a skip message when the
/// environment has no reader to land on.
fn reader_target(info: &TestEnvironmentInfo) -> Option<Target> {
    if info.database_info.instances.len() < 2 {
        eprintln!("[skip] cluster has no reader instances");
        return None;
    }
    match Target::from_reader_endpoint(info) {
        Ok(target) => Some(target),
        Err(_) => {
            eprintln!("[skip] no reader cluster endpoint provisioned");
            None
        }
    }
}

/// Once the topology names the writer, the writer cluster endpoint is replaced
/// with the writer's instance endpoint, and the connection is on the writer.
#[tokio::test]
async fn writer_cluster_substitutes_writer_instance() {
    let info = common::env_info();
    if !require_cluster_mysql(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let writer_id = writer_instance_id(&info).await;

    let landing = landing(&info, &target, &substituting_opts(), Topology::Warm).await;
    assert!(!landing.is_reader, "should be on the writer");
    assert_eq!(landing.instance_id, writer_id);
    assert_eq!(
        landing.connected_host,
        host_for_instance_id(&info, &writer_id),
        "the writer cluster endpoint should be replaced with the writer instance endpoint"
    );
}

/// While the writer is still unknown, the writer cluster endpoint cannot be shown
/// to front the writer, so it is kept. The connection is still verified to be on
/// the writer.
#[tokio::test]
async fn writer_cluster_cold_start_keeps_cluster_endpoint() {
    let info = common::env_info();
    if !require_cluster_mysql(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let writer_id = writer_instance_id(&info).await;

    let landing = landing(&info, &target, &substituting_opts(), Topology::Cold).await;
    assert!(!landing.is_reader, "should be on the writer");
    assert_eq!(landing.instance_id, writer_id);
    assert_eq!(
        landing.connected_host,
        target.host.to_ascii_lowercase(),
        "the writer is unknown on a cold start, so the cluster endpoint should be kept"
    );
}

/// The reader cluster endpoint is replaced with a reader's instance endpoint,
/// and the connection is on a reader.
#[tokio::test]
async fn reader_cluster_substitutes_reader_instance() {
    let info = common::env_info();
    if !require_cluster_mysql(&info) {
        return;
    }
    let Some(target) = reader_target(&info) else {
        return;
    };
    let writer_id = writer_instance_id(&info).await;

    let landing = landing(&info, &target, &substituting_opts(), Topology::Cold).await;
    assert!(landing.is_reader, "should be on a reader");
    assert_ne!(landing.instance_id, writer_id);
    assert!(
        reader_instance_hosts(&info, &writer_id).contains(&landing.connected_host),
        "the reader cluster endpoint should be replaced with a reader instance endpoint, \
         got {}",
        landing.connected_host
    );
}

/// With `round_robin`, several connections through the reader endpoint reach more
/// than one reader. Skipped with fewer than two readers, since a single reader
/// leaves nothing to spread across.
#[tokio::test]
async fn reader_round_robin_spreads_across_readers() {
    let info = common::env_info();
    if !require_cluster_mysql(&info) {
        return;
    }
    let writer_id = writer_instance_id(&info).await;
    let readers = reader_instance_hosts(&info, &writer_id);
    if readers.len() < 2 {
        eprintln!("[skip] cluster has fewer than 2 readers; round-robin has nothing to spread");
        return;
    }
    let Some(target) = reader_target(&info) else {
        return;
    };
    let opts = substituting_opts().prop("initial_connection_host_selector_strategy", "round_robin");

    let attempts = readers.len() * 2;
    let mut seen = HashSet::new();
    for _ in 0..attempts {
        let landing = landing(&info, &target, &opts, Topology::Cold).await;
        assert!(landing.is_reader, "round-robin should only select readers");
        assert!(
            readers.contains(&landing.connected_host),
            "round-robin should only select reader instances, got {}",
            landing.connected_host
        );
        seen.insert(landing.connected_host);
    }
    assert!(
        seen.len() >= 2,
        "round_robin over {attempts} connections should reach at least 2 readers, saw {seen:?}"
    );
}

/// `endpoint_substitution_role=none` keeps the cluster endpoint from the URL even
/// when the topology is available.
#[tokio::test]
async fn no_substitution_keeps_cluster_endpoint() {
    let info = common::env_info();
    if !require_cluster_mysql(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let opts = substituting_opts().prop("endpoint_substitution_role", "none");

    let landing = landing(&info, &target, &opts, Topology::Cold).await;
    assert_eq!(
        landing.connected_host,
        target.host.to_ascii_lowercase(),
        "substitution is disabled, so the cluster endpoint should be kept"
    );
}

/// An instance endpoint is used as given, even with the topology available.
#[tokio::test]
async fn instance_endpoint_is_not_substituted() {
    let info = common::env_info();
    if !require_cluster_mysql(&info) {
        return;
    }
    let instance = info
        .database_info
        .instances
        .last()
        .expect("at least one instance");
    let mut target = Target::from_env_info(&info).expect("cluster endpoint target");
    target.host = instance.host.clone();
    target.port = instance.port;

    let landing = landing(&info, &target, &substituting_opts(), Topology::Cold).await;
    assert_eq!(landing.instance_id, instance.instance_id);
    assert_eq!(landing.connected_host, instance.host.to_ascii_lowercase());
}
