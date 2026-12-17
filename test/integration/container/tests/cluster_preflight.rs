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

//! Multi-instance cluster preflight.
//!
//! Validates that a failover-capable environment was provisioned correctly,
//! independent of the failover plugin, so a provisioning problem is reported
//! here rather than as a confusing failure in the failover suite.
//!
//! Checks the instance count, that every instance is individually reachable and
//! reports its id, that the RDS API identifies exactly one writer, and that the
//! per-instance, cluster, and reader Toxiproxy endpoints all answer. Whether
//! `instances[0]` is the writer is logged, not asserted — there is no
//! writer-first reordering, so this only records whether one is needed.

mod common;

use aws_advanced_rust_wrapper_sqlx_mysql::{App as MysqlApp, AwsMySqlConnection};
use aws_advanced_rust_wrapper_sqlx_postgres::{App as PgApp, AwsPgConnection};
use aws_rust_integration_tests::{
    DatabaseEngine, DatabaseEngineDeployment, Target, TestEnvironmentFeatures, TestEnvironmentInfo,
    aurora_util, instance_id_sql, require_deployment_any, require_feature, skip_for_feature,
    sqlx_mysql_url, sqlx_pg_url, toxiproxy::ProxyRegistry,
};

/// Connect to one specific instance (non-proxied, plugins disabled) and return
/// the instance id it reports, proving the node is reachable and live.
async fn reported_instance_id(info: &TestEnvironmentInfo, target: &Target) -> String {
    use sqlx::Row;
    let sql = instance_id_sql(info.request.engine, info.request.deployment)
        .expect("failover deployments always have an instance-id query");
    match info.request.engine {
        DatabaseEngine::Pg => {
            let app = PgApp::new();
            let mut conn = AwsPgConnection::connect(&app, &sqlx_pg_url(target))
                .await
                .expect("connect to instance (pg)");
            let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_one(&mut conn)
                .await
                .expect("instance-id query (pg)");
            row.get::<String, _>(0)
        }
        DatabaseEngine::Mysql => {
            let app = MysqlApp::new();
            let mut conn = AwsMySqlConnection::connect(&app, &sqlx_mysql_url(target))
                .await
                .expect("connect to instance (mysql)");
            let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_one(&mut conn)
                .await
                .expect("instance-id query (mysql)");
            row.get::<String, _>(0)
        }
    }
}

#[tokio::test]
async fn multi_instance_cluster_preflight() {
    let info = common::env_info();
    if require_feature(&info, TestEnvironmentFeatures::FailoverSupported).skip_logged() {
        return;
    }
    if require_feature(&info, TestEnvironmentFeatures::NetworkOutagesEnabled).skip_logged() {
        return;
    }
    if skip_for_feature(&info, TestEnvironmentFeatures::Performance).skip_logged() {
        return;
    }
    // Same deployment gate as the failover suite. A single-instance deployment
    // carries the FAILOVER_SUPPORTED feature but has no reader, no cluster
    // failover API, and no `rdsDbName` in the environment info, so every check
    // below would fail for reasons that say nothing about provisioning.
    if require_deployment_any(
        &info,
        &[
            DatabaseEngineDeployment::Aurora,
            DatabaseEngineDeployment::RdsMultiAzCluster,
        ],
    )
    .skip_logged()
    {
        return;
    }

    let instances = &info.database_info.instances;

    // 1. Instance count matches the request.
    assert_eq!(
        instances.len(),
        info.request.num_of_instances as usize,
        "provisioned instance count ({}) does not match requested num_of_instances ({})",
        instances.len(),
        info.request.num_of_instances
    );
    // The Aurora tasks provision a single-instance cell alongside the multi-instance
    // one. A single instance has no reader to fail over to, so skip rather than fail:
    // nothing below would be checking provisioning any more.
    if instances.len() < 2 {
        eprintln!(
            "[skip] failover preflight needs at least 2 instances, got {}",
            instances.len()
        );
        return;
    }

    // 2. Every instance is reachable and reports its id.
    for (index, instance) in instances.iter().enumerate() {
        let target = Target::from_instance(&info, index).expect("resolve instance target");
        let reported = reported_instance_id(&info, &target).await;
        assert!(
            !reported.is_empty(),
            "instance at index {index} ({}) returned an empty id",
            instance.instance_id
        );
        log::info!(
            "[preflight] instance[{index}] endpoint-id={}, reported-id={reported}",
            instance.instance_id
        );
    }

    // 3. The RDS API identifies exactly one writer.
    let util = aurora_util::AuroraTestUtility::new(&info)
        .await
        .expect("build AuroraTestUtility");
    let writer = util
        .writer_instance_id()
        .await
        .expect("RDS API should report a writer");

    // 4. Record whether instances[0] is the writer. The Rust host does not
    //    reorder instances writer-first, so this documents whether failover tests
    //    must resolve the writer via the RDS API rather than trusting index 0.
    let first_is_writer = instances[0].instance_id.eq_ignore_ascii_case(&writer);
    log::info!(
        "[preflight] RDS writer={writer}, instances[0]={}, instances[0]_is_writer={first_is_writer}",
        instances[0].instance_id
    );

    // 5. Every provisioned proxy is reachable, including the cluster and reader
    //    endpoint proxies. This exercises the host's per-instance proxy loop with
    //    more than one instance.
    let registry = ProxyRegistry::from_env_info(&info).expect("build proxy registry");
    registry
        .verify_all_proxies_reachable()
        .await
        .expect("all provisioned proxies should be reachable");
    assert!(
        registry.has_cluster(),
        "cluster endpoint proxy should be registered for a failover deployment"
    );
    assert!(
        registry.has_cluster_read_only(),
        "cluster read-only endpoint proxy should be registered for a failover deployment"
    );
}
