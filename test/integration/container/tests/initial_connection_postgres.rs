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

//! Initial connection strategy plugin integration tests (PostgreSQL, Aurora and
//! Multi-AZ DB cluster).
//!
//! Exercises the plugin end to end against a provisioned Aurora or Multi-AZ DB
//! cluster:
//! connecting through the wrapper with `wrapper_plugins=initial_connection` and
//! asserting both where the connection lands and which host the wrapper
//! registered it against. The registered host is the instance endpoint when the
//! plugin substituted, and the URL endpoint when it did not.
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
//! hard-fails without it) and self-gate to PG on Aurora or a Multi-AZ DB
//! cluster. Cases needing readers
//! soft-skip when the environment does not provide them.

mod common;

use std::collections::HashSet;

use aws_advanced_rust_wrapper_core::HostSpec;
use aws_advanced_rust_wrapper_sqlx_postgres::AwsPgConnection;
use aws_advanced_rust_wrapper_tokio_postgres::{App, AwsGenericClient, connect};
use aws_rust_integration_tests::aurora_util::AuroraTestUtility;
use aws_rust_integration_tests::{
    DatabaseEngine, DatabaseEngineDeployment, Target, TestEnvironmentInfo, WrapperOpts,
    instance_id_sql, require_deployment_any, rustls_config, sqlx_pg_url_with_opts,
    tokio_conn_str_with_opts,
};
use tokio_postgres_rustls::MakeRustlsConnect;

const PLUGIN: &str = "initial_connection";

/// Long enough for the topology monitor's first fetch on a freshly opened cluster.
const TOPOLOGY_WAIT_MS: &str = "10000";

/// Where a connection landed.
struct Landing {
    /// Instance id reported by the database.
    instance_id: String,
    /// Host the wrapper registered the connection against.
    connected_host: String,
}

/// Gate to PG on a deployment with cluster endpoints (Aurora or a Multi-AZ DB
/// cluster); soft-skip otherwise. The plugin's substitution applies to cluster
/// endpoints, which a Multi-AZ DB instance does not have.
fn require_cluster_pg(info: &TestEnvironmentInfo) -> bool {
    if info.request.engine != DatabaseEngine::Pg {
        eprintln!("[skip] engine {:?} is not PG", info.request.engine);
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

async fn tokio_landing(
    info: &TestEnvironmentInfo,
    target: &Target,
    opts: &WrapperOpts,
    topology: Topology,
) -> Landing {
    let sql = instance_id_sql(info.request.engine, info.request.deployment)
        .expect("cluster deployments have an instance-id query");
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = App::new();
    let conn_str = tokio_conn_str_with_opts(target, opts);
    if topology == Topology::Warm {
        drop(
            connect(&app, &conn_str, tls.clone())
                .await
                .expect("tokio-postgres warm-up connect through the wrapper"),
        );
    }
    let mut client = connect(&app, &conn_str, tls)
        .await
        .expect("tokio-postgres connect through the wrapper");
    let row = client.query_one(sql, &[]).await.expect("instance-id query");
    Landing {
        instance_id: row.get(0),
        connected_host: connected_host(client.container().plugin_service().current_host()),
    }
}

async fn sqlx_landing(
    info: &TestEnvironmentInfo,
    target: &Target,
    opts: &WrapperOpts,
    topology: Topology,
) -> Landing {
    use sqlx::Row;
    let sql = instance_id_sql(info.request.engine, info.request.deployment)
        .expect("cluster deployments have an instance-id query");
    let app = App::new();
    let url = sqlx_pg_url_with_opts(target, opts);
    if topology == Topology::Warm {
        drop(
            AwsPgConnection::connect(&app, &url)
                .await
                .expect("sqlx-postgres warm-up connect through the wrapper"),
        );
    }
    let mut conn = AwsPgConnection::connect(&app, &url)
        .await
        .expect("sqlx-postgres connect through the wrapper");
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .fetch_one(&mut conn)
        .await
        .expect("instance-id query");
    Landing {
        instance_id: row.get(0),
        connected_host: connected_host(conn.container().plugin_service().current_host()),
    }
}

fn connected_host(host: Option<HostSpec>) -> String {
    host.expect("the wrapper registers a current host after connecting")
        .host
        .to_ascii_lowercase()
}

/// SQL that returns the current writer's instance id on Aurora PG. The writer
/// is the member whose replica-status session is the master session.
const AURORA_PG_WRITER_ID_SQL: &str =
    "SELECT server_id FROM aurora_replica_status() WHERE session_id = 'MASTER_SESSION_ID'";

/// The current writer's instance id, resolved live from the cluster.
///
/// Which cluster member is the writer is not fixed (it is elected and can move),
/// so the provisioning order in `database_info` cannot be trusted. On Aurora,
/// query it over a plain connection to the cluster endpoint. A Multi-AZ DB
/// cluster has no equivalent of `aurora_replica_status()`, so ask the RDS API.
async fn writer_instance_id(info: &TestEnvironmentInfo) -> String {
    use sqlx::Row;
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
    let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url_with_opts(&target, &no_plugins()))
        .await
        .expect("connect to resolve the writer id");
    let row = sqlx::query(AURORA_PG_WRITER_ID_SQL)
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

// ─── Writer cluster substitution ─────────────────────────────────────────────

/// Once the topology names the writer, the writer cluster endpoint is replaced
/// with the writer's instance endpoint, and the connection is on the writer.
#[tokio::test]
async fn tokio_writer_cluster_substitutes_writer_instance() {
    let info = common::env_info();
    if !require_cluster_pg(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let writer_id = writer_instance_id(&info).await;

    let landing = tokio_landing(&info, &target, &substituting_opts(), Topology::Warm).await;
    assert_eq!(landing.instance_id, writer_id);
    assert_eq!(
        landing.connected_host,
        host_for_instance_id(&info, &writer_id),
        "the writer cluster endpoint should be replaced with the writer instance endpoint"
    );
}

#[tokio::test]
async fn sqlx_writer_cluster_substitutes_writer_instance() {
    let info = common::env_info();
    if !require_cluster_pg(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let writer_id = writer_instance_id(&info).await;

    let landing = sqlx_landing(&info, &target, &substituting_opts(), Topology::Warm).await;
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
async fn sqlx_writer_cluster_cold_start_keeps_cluster_endpoint() {
    let info = common::env_info();
    if !require_cluster_pg(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let writer_id = writer_instance_id(&info).await;

    let landing = sqlx_landing(&info, &target, &substituting_opts(), Topology::Cold).await;
    assert_eq!(landing.instance_id, writer_id);
    assert_eq!(
        landing.connected_host,
        target.host.to_ascii_lowercase(),
        "the writer is unknown on a cold start, so the cluster endpoint should be kept"
    );
}

// ─── Reader cluster substitution ─────────────────────────────────────────────

/// The reader cluster endpoint is replaced with a reader's instance endpoint,
/// and the connection is not on the writer.
#[tokio::test]
async fn tokio_reader_cluster_substitutes_reader_instance() {
    let info = common::env_info();
    if !require_cluster_pg(&info) {
        return;
    }
    let Some(target) = reader_target(&info) else {
        return;
    };
    let writer_id = writer_instance_id(&info).await;

    let landing = tokio_landing(&info, &target, &substituting_opts(), Topology::Cold).await;
    assert_ne!(landing.instance_id, writer_id);
    assert!(
        reader_instance_hosts(&info, &writer_id).contains(&landing.connected_host),
        "the reader cluster endpoint should be replaced with a reader instance endpoint, \
         got {}",
        landing.connected_host
    );
}

#[tokio::test]
async fn sqlx_reader_cluster_substitutes_reader_instance() {
    let info = common::env_info();
    if !require_cluster_pg(&info) {
        return;
    }
    let Some(target) = reader_target(&info) else {
        return;
    };
    let writer_id = writer_instance_id(&info).await;

    let landing = sqlx_landing(&info, &target, &substituting_opts(), Topology::Cold).await;
    assert_ne!(landing.instance_id, writer_id);
    assert!(
        reader_instance_hosts(&info, &writer_id).contains(&landing.connected_host),
        "the reader cluster endpoint should be replaced with a reader instance endpoint, \
         got {}",
        landing.connected_host
    );
}

// ─── RoundRobin spread across readers ────────────────────────────────────────

/// With `round_robin`, several connections through the reader endpoint reach more
/// than one reader. Skipped with fewer than two readers, since a single reader
/// leaves nothing to spread across.
#[tokio::test]
async fn sqlx_reader_round_robin_spreads_across_readers() {
    let info = common::env_info();
    if !require_cluster_pg(&info) {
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
        let landing = sqlx_landing(&info, &target, &opts, Topology::Cold).await;
        assert!(
            readers.contains(&landing.connected_host),
            "round-robin should only select readers, got {}",
            landing.connected_host
        );
        seen.insert(landing.connected_host);
    }
    assert!(
        seen.len() >= 2,
        "round_robin over {attempts} connections should reach at least 2 readers, saw {seen:?}"
    );
}

// ─── No substitution ─────────────────────────────────────────────────────────

/// `endpoint_substitution_role=none` keeps the cluster endpoint from the URL even
/// when the topology is available.
#[tokio::test]
async fn tokio_no_substitution_keeps_cluster_endpoint() {
    let info = common::env_info();
    if !require_cluster_pg(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let opts = substituting_opts().prop("endpoint_substitution_role", "none");

    let landing = tokio_landing(&info, &target, &opts, Topology::Cold).await;
    assert_eq!(
        landing.connected_host,
        target.host.to_ascii_lowercase(),
        "substitution is disabled, so the cluster endpoint should be kept"
    );
}

#[tokio::test]
async fn sqlx_no_substitution_keeps_cluster_endpoint() {
    let info = common::env_info();
    if !require_cluster_pg(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let opts = substituting_opts().prop("endpoint_substitution_role", "none");

    let landing = sqlx_landing(&info, &target, &opts, Topology::Cold).await;
    assert_eq!(
        landing.connected_host,
        target.host.to_ascii_lowercase(),
        "substitution is disabled, so the cluster endpoint should be kept"
    );
}

/// An instance endpoint is used as given, even with the topology available.
#[tokio::test]
async fn sqlx_instance_endpoint_is_not_substituted() {
    let info = common::env_info();
    if !require_cluster_pg(&info) {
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

    let landing = sqlx_landing(&info, &target, &substituting_opts(), Topology::Cold).await;
    assert_eq!(landing.instance_id, instance.instance_id);
    assert_eq!(landing.connected_host, instance.host.to_ascii_lowercase());
}
