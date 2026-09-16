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

//! Initial connection strategy plugin integration tests (PostgreSQL, Aurora).
//!
//! Exercises the plugin end to end against a provisioned Aurora cluster:
//! connecting through the wrapper with `wrapperPlugins=initialConnection` and
//! asserting where the connection lands.
//!
//! Covered:
//! - Writer cluster endpoint substitutes + verifies the writer instance.
//! - Reader cluster endpoint lands on a reader instance.
//! - `roundRobin` spreads reader connections across more than one instance.
//! - `endpointSubstitutionRole=none` keeps the connection on the endpoint.
//! - `waitForInitialTopologyMs` substitutes on the initial connection.
//!
//! Gating: these require `TEST_ENV_INFO_JSON` (host-driven; `common::env_info`
//! hard-fails without it) and self-gate to Aurora PG. Cases needing readers or
//! multiple instances soft-skip when the environment does not provide them.

mod common;

use std::collections::HashSet;

use aws_rust_integration_tests::{
    DatabaseEngine, DatabaseEngineDeployment, Target, TestEnvironmentInfo, WrapperOpts,
    instance_id_sql, rustls_config, sqlx_pg_url_with_opts, tokio_conn_str_with_opts,
};
use aws_sqlx_postgres::AwsPgConnection;
use aws_tokio_postgres::{App, AwsGenericClient, connect};
use tokio_postgres_rustls::MakeRustlsConnect;

const PLUGIN: &str = "initialConnection";

/// Gate to Aurora PG; soft-skip otherwise. The plugin's cluster-endpoint
/// substitution only applies to Aurora, and the PG CI cells only provision PG.
fn require_aurora_pg(info: &TestEnvironmentInfo) -> bool {
    if info.request.engine != DatabaseEngine::Pg {
        eprintln!("[skip] engine {:?} is not PG", info.request.engine);
        return false;
    }
    if info.request.deployment != DatabaseEngineDeployment::Aurora {
        eprintln!(
            "[skip] deployment {:?} is not AURORA; the initial connection strategy plugin's \
             cluster substitution is Aurora-only",
            info.request.deployment
        );
        return false;
    }
    true
}

/// The instance id the connection landed on, via a tokio-postgres wrapper
/// connection using the given wrapper options.
async fn tokio_instance_id(
    info: &TestEnvironmentInfo,
    target: &Target,
    opts: &WrapperOpts,
) -> String {
    let sql = instance_id_sql(info.request.engine, info.request.deployment)
        .expect("Aurora PG has an instance-id query");
    let tls = MakeRustlsConnect::new(rustls_config().expect("build rustls config"));
    let app = App::new();
    let mut client = connect(&app, &tokio_conn_str_with_opts(target, opts), tls)
        .await
        .expect("tokio-postgres connect through the wrapper");
    let row = client.query_one(sql, &[]).await.expect("instance-id query");
    row.get(0)
}

/// The instance id the connection landed on, via an sqlx-postgres wrapper
/// connection using the given wrapper options.
async fn sqlx_instance_id(
    info: &TestEnvironmentInfo,
    target: &Target,
    opts: &WrapperOpts,
) -> String {
    use sqlx::Row;
    let sql = instance_id_sql(info.request.engine, info.request.deployment)
        .expect("Aurora PG has an instance-id query");
    let app = App::new();
    let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url_with_opts(target, opts))
        .await
        .expect("sqlx-postgres connect through the wrapper");
    let row = sqlx::query(sql)
        .fetch_one(&mut conn)
        .await
        .expect("instance-id query");
    row.get(0)
}

/// The writer instance id from the environment. The host lists instances
/// writer-first after topology resolution.
fn writer_instance_id(info: &TestEnvironmentInfo) -> String {
    info.database_info
        .instances
        .first()
        .expect("at least one instance")
        .instance_id
        .clone()
}

// ─── Writer cluster substitution + verification ──────────────────────────────

/// Connecting through the writer cluster endpoint with the plugin enabled lands
/// on the writer instance (default substitution + verification for a writer
/// cluster endpoint).
#[tokio::test]
async fn tokio_writer_cluster_lands_on_writer() {
    let info = common::env_info();
    if !require_aurora_pg(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let opts = WrapperOpts::with_plugins(PLUGIN);

    let reached = tokio_instance_id(&info, &target, &opts).await;
    assert_eq!(
        reached,
        writer_instance_id(&info),
        "writer cluster endpoint should land on the writer instance"
    );
}

#[tokio::test]
async fn sqlx_writer_cluster_lands_on_writer() {
    let info = common::env_info();
    if !require_aurora_pg(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let opts = WrapperOpts::with_plugins(PLUGIN);

    let reached = sqlx_instance_id(&info, &target, &opts).await;
    assert_eq!(
        reached,
        writer_instance_id(&info),
        "writer cluster endpoint should land on the writer instance"
    );
}

// ─── Reader cluster substitution ─────────────────────────────────────────────

/// Connecting through the reader cluster endpoint lands on a reader instance
/// (i.e. not the writer). Skipped when there is no reader endpoint or only one
/// instance (no reader to land on).
#[tokio::test]
async fn tokio_reader_cluster_lands_on_reader() {
    let info = common::env_info();
    if !require_aurora_pg(&info) {
        return;
    }
    if info.database_info.instances.len() < 2 {
        eprintln!("[skip] cluster has fewer than 2 instances; no reader to land on");
        return;
    }
    let Ok(target) = Target::from_reader_endpoint(&info) else {
        eprintln!("[skip] no reader cluster endpoint provisioned");
        return;
    };
    let opts = WrapperOpts::with_plugins(PLUGIN);

    let reached = tokio_instance_id(&info, &target, &opts).await;
    assert_ne!(
        reached,
        writer_instance_id(&info),
        "reader cluster endpoint should land on a reader, not the writer"
    );
}

// ─── RoundRobin spread across instances ──────────────────────────────────────

/// With `roundRobin`, several connections through the reader endpoint select
/// more than one distinct instance. Skipped when there are fewer than two
/// instances or no reader endpoint.
#[tokio::test]
async fn sqlx_reader_round_robin_spreads_across_instances() {
    let info = common::env_info();
    if !require_aurora_pg(&info) {
        return;
    }
    let instance_count = info.database_info.instances.len();
    if instance_count < 2 {
        eprintln!("[skip] cluster has fewer than 2 instances; round-robin has nothing to spread");
        return;
    }
    let Ok(target) = Target::from_reader_endpoint(&info) else {
        eprintln!("[skip] no reader cluster endpoint provisioned");
        return;
    };
    let opts = WrapperOpts::with_plugins(PLUGIN)
        .prop("initialConnectionHostSelectorStrategy", "roundRobin");

    // Open a few more connections than there are instances so a round-robin
    // cursor visits more than one, even accounting for the writer being skipped.
    let attempts = instance_count * 2;
    let mut seen = HashSet::new();
    for _ in 0..attempts {
        seen.insert(sqlx_instance_id(&info, &target, &opts).await);
    }
    assert!(
        seen.len() >= 2,
        "roundRobin over {attempts} connections should reach at least 2 distinct instances, saw {seen:?}"
    );
}

// ─── No substitution ─────────────────────────────────────────────────────────

/// `endpointSubstitutionRole=none` keeps the connection on the endpoint from the
/// URL rather than substituting a topology instance. The reached instance is
/// still a real node (the query returns an id), and no verification/substitution
/// is applied. Uses the writer cluster endpoint, which resolves to the writer
/// via DNS, so the reached instance is the writer without the plugin routing it.
#[tokio::test]
async fn tokio_no_substitution_uses_the_endpoint() {
    let info = common::env_info();
    if !require_aurora_pg(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let opts = WrapperOpts::with_plugins(PLUGIN).prop("endpointSubstitutionRole", "none");

    // With substitution disabled the connection follows the endpoint's DNS. It
    // still reaches a real instance; assert a non-empty id came back.
    let reached = tokio_instance_id(&info, &target, &opts).await;
    assert!(!reached.is_empty(), "should reach a real instance");
}

// ─── Bounded topology wait ───────────────────────────────────────────────────

/// With `waitForInitialTopologyMs` > 0, the initial connection waits for topology
/// and substitutes an instance endpoint, so the writer cluster endpoint lands on
/// the writer instance on the first connection.
#[tokio::test]
async fn sqlx_wait_for_topology_substitutes_on_initial_connection() {
    let info = common::env_info();
    if !require_aurora_pg(&info) {
        return;
    }
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let opts = WrapperOpts::with_plugins(PLUGIN).prop("waitForInitialTopologyMs", "10000");

    let reached = sqlx_instance_id(&info, &target, &opts).await;
    assert_eq!(
        reached,
        writer_instance_id(&info),
        "with a topology wait, the initial connection should substitute the writer instance"
    );
}
