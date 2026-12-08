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

//! `auto_read_write_splitting` plugin integration tests.
//!
//! The plugin picks the instance from the SQL: a plain read goes to a reader,
//! anything else goes to the writer, and a `/*@reader*/`, `/*@writer*/` or
//! `/*@keep*/` hint overrides that. Rust has no `setReadOnly`, so a test moves
//! the connection with a `SELECT` to reach a reader and a write to reach the
//! writer.
//!
//! Every test reads where the connection landed with the instance-id query, so
//! that query must not move the connection itself.
//!
//! Gated on an Aurora or RDS multi-az-cluster deployment with 2+ instances. The
//! outage tests also need `NETWORK_OUTAGES_ENABLED`, and the failover tests
//! `FAILOVER_SUPPORTED`.

mod common;

use aws_rust_integration_tests::aurora_util::{self, AuroraTestUtility};
use aws_rust_integration_tests::{
    DatabaseEngineDeployment, FailoverKind, Target, TestDriver, TestEnvironmentFeatures,
    TestEnvironmentInfo, allowed_drivers, install_proxied_host_hook, instance_id_sql,
    plugin_conn_str, proxied_host_pattern, require_deployment_any, require_feature,
    toxiproxy::ProxyRegistry,
};
use common::{
    FAILOVER_QUERY_TIMEOUT, ProxiedTls, TestApp, TestConn, TestError, all_instance_ids, classify,
    instance_index, proxied_instance_target, wait_for_healthy_cluster,
};

type RwApp = TestApp<ProxiedTls>;
type RwConn = TestConn<ProxiedTls>;

const PLUGINS: &str = "sql_parser,auto_read_write_splitting";
const PLUGINS_WITH_FAILOVER: &str = "sql_parser,auto_read_write_splitting,failover";

/// A write both engines accept. The primary key is required because RDS
/// multi-az clusters enforce `sql_require_primary_key`.
const WRITE_SQL: &str = "CREATE TEMPORARY TABLE IF NOT EXISTS auto_rw_write (id INT PRIMARY KEY)";

// ===== Setup =====

struct RwCtx {
    driver: TestDriver,
    util: AuroraTestUtility,
    /// The instance-id query with a `/*@keep*/` hint, so reading where the
    /// connection landed does not route it: a plain `SELECT` would move a
    /// connection that a write just put on the writer back to a reader.
    instance_id_sql: String,
}

/// Toxiproxy access, for cells that can cut connectivity.
struct OutageCtx {
    registry: ProxyRegistry,
    host_pattern: String,
}

async fn setup(info: &TestEnvironmentInfo, min_instances: usize) -> Option<RwCtx> {
    if require_deployment_any(
        info,
        &[
            DatabaseEngineDeployment::Aurora,
            DatabaseEngineDeployment::RdsMultiAzCluster,
        ],
    )
    .skip_logged()
    {
        return None;
    }
    let instance_count = info.database_info.instances.len();
    if instance_count < min_instances {
        eprintln!("[skip] needs at least {min_instances} instances, got {instance_count}");
        return None;
    }
    let Some(driver) = allowed_drivers(info).first().copied() else {
        eprintln!("[skip] no driver enabled for this environment");
        return None;
    };
    let instance_id_sql = format!(
        "/*@keep*/ {}",
        instance_id_sql(info.request.engine, info.request.deployment)
            .expect("Aurora and multi-az-cluster have an instance-id query")
    );
    let util = AuroraTestUtility::new(info)
        .await
        .expect("build AuroraTestUtility");
    // Start every test from a settled cluster: an earlier test's failover can
    // leave an instance restarting or the cluster still modifying.
    wait_for_healthy_cluster(&util, info).await;
    Some(RwCtx {
        driver,
        util,
        instance_id_sql,
    })
}

/// [`setup`] plus the outage gate. Re-enables every proxy, so an earlier test
/// cannot leave this one half-partitioned.
async fn setup_outage(
    info: &TestEnvironmentInfo,
    min_instances: usize,
) -> Option<(RwCtx, OutageCtx)> {
    if require_feature(info, TestEnvironmentFeatures::NetworkOutagesEnabled).skip_logged() {
        return None;
    }
    let ctx = setup(info, min_instances).await?;

    install_proxied_host_hook();
    let registry = ProxyRegistry::from_env_info(info).expect("build proxy registry");
    let host_pattern = proxied_host_pattern(info).expect("build proxied host pattern");

    registry
        .enable_all_connectivity_strict()
        .await
        .expect("restore connectivity before the test starts");

    Some((
        ctx,
        OutageCtx {
            registry,
            host_pattern,
        },
    ))
}

impl RwCtx {
    async fn open(&self, target: &Target, plugins: &str) -> (RwApp, RwConn) {
        self.open_with(target, plugins, None).await
    }

    async fn open_proxied(
        &self,
        outage: &OutageCtx,
        target: &Target,
        plugins: &str,
    ) -> (RwApp, RwConn) {
        self.open_with(target, plugins, Some(&outage.host_pattern))
            .await
    }

    async fn open_with(
        &self,
        target: &Target,
        plugins: &str,
        host_pattern: Option<&str>,
    ) -> (RwApp, RwConn) {
        let conn_str = plugin_conn_str(self.driver, target, plugins, host_pattern, &[]);
        let app = RwApp::proxied(self.driver);
        let conn = app
            .connect(&conn_str)
            .await
            .unwrap_or_else(|e| panic!("connect through the wrapper: {e:?}"));
        (app, conn)
    }

    async fn instance_id(&self, conn: &mut RwConn) -> String {
        conn.fetch_instance_id(&self.instance_id_sql)
            .await
            .expect("instance-id query")
    }

    /// Run a plain read and return where the connection landed.
    async fn read(&self, conn: &mut RwConn) -> String {
        self.try_read(conn).await.expect("plain read")
    }

    async fn try_read(&self, conn: &mut RwConn) -> Result<String, TestError> {
        conn.execute("SELECT 1").await?;
        conn.fetch_instance_id(&self.instance_id_sql).await
    }

    /// Run a write and return where the connection landed.
    async fn write(&self, conn: &mut RwConn) -> String {
        conn.execute(WRITE_SQL).await.expect("write");
        self.instance_id(conn).await
    }
}

fn same_instance(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

// ===== Routing =====

/// Reads move to a reader, writes move back to the writer, and the next read
/// reuses the reader the connection already had.
#[tokio::test]
async fn reads_route_to_a_reader_and_writes_to_the_writer() {
    let info = common::env_info();
    let Some(ctx) = setup(&info, 2).await else {
        return;
    };
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let (_app, mut conn) = ctx.open(&target, PLUGINS).await;

    let writer = ctx.instance_id(&mut conn).await;
    assert!(aurora_util::verify_writer(&ctx.util, &writer).await);

    let reader = ctx.read(&mut conn).await;
    assert!(
        !same_instance(&reader, &writer),
        "a read should route to a reader, but stayed on the writer '{writer}'"
    );

    let after_write = ctx.write(&mut conn).await;
    assert!(
        same_instance(&after_write, &writer),
        "a write should route to the writer '{writer}', landed on '{after_write}'"
    );

    let after_second_read = ctx.read(&mut conn).await;
    assert!(
        same_instance(&after_second_read, &reader),
        "the second read should reuse reader '{reader}', landed on '{after_second_read}'"
    );
}

#[tokio::test]
async fn writer_hint_keeps_a_read_on_the_writer() {
    let info = common::env_info();
    let Some(ctx) = setup(&info, 2).await else {
        return;
    };
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let (_app, mut conn) = ctx.open(&target, PLUGINS).await;

    let writer = ctx.instance_id(&mut conn).await;
    conn.execute("/*@writer*/ SELECT 1")
        .await
        .expect("hinted read");

    let current = ctx.instance_id(&mut conn).await;
    assert!(
        same_instance(&current, &writer),
        "/*@writer*/ should keep the read on the writer '{writer}', landed on '{current}'"
    );
}

/// `BEGIN` is transaction control, so it routes to the writer, and the read
/// inside the transaction stays there.
#[tokio::test]
async fn a_transaction_runs_on_the_writer() {
    let info = common::env_info();
    let Some(ctx) = setup(&info, 2).await else {
        return;
    };
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let (_app, mut conn) = ctx.open(&target, PLUGINS).await;

    let writer = ctx.instance_id(&mut conn).await;
    ctx.read(&mut conn).await;

    conn.execute("BEGIN").await.expect("begin");
    let in_transaction = ctx.read(&mut conn).await;
    conn.execute("COMMIT").await.expect("commit");

    assert!(
        same_instance(&in_transaction, &writer),
        "a read inside the transaction should stay on the writer '{writer}', landed on \
         '{in_transaction}'"
    );
}

/// The hint is the only way to start a transaction on a reader, since `BEGIN`
/// on its own routes to the writer.
#[tokio::test]
async fn a_reader_hinted_transaction_stays_on_the_reader() {
    let info = common::env_info();
    let Some(ctx) = setup(&info, 2).await else {
        return;
    };
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let (_app, mut conn) = ctx.open(&target, PLUGINS).await;

    let reader = ctx.read(&mut conn).await;

    conn.execute("/*@reader*/ START TRANSACTION READ ONLY")
        .await
        .expect("start a read-only transaction");
    let in_transaction = ctx.read(&mut conn).await;
    conn.execute("COMMIT").await.expect("commit");

    assert!(
        same_instance(&in_transaction, &reader),
        "the transaction should stay on reader '{reader}', landed on '{in_transaction}'"
    );
}

/// Closing a connection with an open transaction must discard it, also after
/// the connection has switched from a reader to the writer.
#[tokio::test]
async fn closing_after_a_switch_does_not_commit() {
    let info = common::env_info();
    let Some(ctx) = setup(&info, 2).await else {
        return;
    };
    let target = Target::from_env_info(&info).expect("cluster endpoint target");
    let (_setup_app, mut setup_conn) = ctx.open(&target, PLUGINS).await;
    setup_conn
        .execute("DROP TABLE IF EXISTS auto_rw_close")
        .await
        .expect("drop table");
    setup_conn
        .execute("CREATE TABLE auto_rw_close (id INT PRIMARY KEY)")
        .await
        .expect("create table");

    {
        let (_app, mut conn) = ctx.open(&target, PLUGINS).await;
        ctx.read(&mut conn).await;
        conn.execute("BEGIN").await.expect("begin");
        conn.execute("INSERT INTO auto_rw_close VALUES (1)")
            .await
            .expect("insert");
    }

    // Counted on the writer, because replica lag could hide a committed row on a reader.
    let count = setup_conn
        .fetch_i64("/*@writer*/ SELECT COUNT(*) FROM auto_rw_close")
        .await
        .expect("count rows");
    setup_conn
        .execute("DROP TABLE IF EXISTS auto_rw_close")
        .await
        .expect("drop table");
    assert_eq!(count, 0, "closing the connection committed the insert");
}

// ===== Initial connection =====

/// A connection opened on a reader serves reads there instead of picking
/// another reader.
#[tokio::test]
async fn a_connection_to_a_reader_instance_keeps_reads_there() {
    let info = common::env_info();
    let Some(ctx) = setup(&info, 2).await else {
        return;
    };
    let reader = ctx
        .util
        .random_reader_instance_id()
        .await
        .expect("reader id");
    let target = Target::from_instance(&info, instance_index(&info, &reader))
        .expect("reader instance target");
    let (_app, mut conn) = ctx.open(&target, PLUGINS).await;

    let after_read = ctx.read(&mut conn).await;
    assert!(
        same_instance(&after_read, &reader),
        "the read should stay on reader '{reader}', landed on '{after_read}'"
    );

    let after_write = ctx.write(&mut conn).await;
    assert!(
        aurora_util::verify_writer(&ctx.util, &after_write).await,
        "the write should route to the writer, landed on '{after_write}'"
    );
}

#[tokio::test]
async fn a_connection_to_the_reader_endpoint_keeps_reads_there() {
    let info = common::env_info();
    let Some(ctx) = setup(&info, 2).await else {
        return;
    };
    let target = Target::from_reader_endpoint(&info).expect("reader endpoint target");
    let (_app, mut conn) = ctx.open(&target, PLUGINS).await;

    let initial = ctx.instance_id(&mut conn).await;
    let after_read = ctx.read(&mut conn).await;
    assert!(
        same_instance(&after_read, &initial),
        "the read should stay on '{initial}', landed on '{after_read}'"
    );

    let after_write = ctx.write(&mut conn).await;
    assert!(
        aurora_util::verify_writer(&ctx.util, &after_write).await,
        "the write should route to the writer, landed on '{after_write}'"
    );
}

// ===== Unreachable instances =====

/// With every reader unreachable, a read runs on the writer instead of
/// failing, and routes to a reader again once they are back.
#[tokio::test]
async fn reads_fall_back_to_the_writer_when_all_readers_are_down() {
    let info = common::env_info();
    let Some((ctx, outage)) = setup_outage(&info, 2).await else {
        return;
    };
    let writer = ctx.util.writer_instance_id().await.expect("writer id");
    let (_app, mut conn) = ctx
        .open_proxied(&outage, &proxied_instance_target(&info, &writer), PLUGINS)
        .await;

    let _ = outage
        .registry
        .disable_cluster_read_only_connectivity()
        .await;
    for id in all_instance_ids(&info) {
        if !same_instance(&id, &writer) {
            outage
                .registry
                .disable_connectivity(&id)
                .await
                .expect("disable reader");
        }
    }

    let during_outage = ctx.try_read(&mut conn).await;
    outage.registry.enable_all_connectivity().await;
    let during_outage = during_outage.expect("the read should fall back to the writer");
    assert!(
        same_instance(&during_outage, &writer),
        "the read should fall back to the writer '{writer}', landed on '{during_outage}'"
    );

    let after_recovery = ctx.read(&mut conn).await;
    assert!(
        !same_instance(&after_recovery, &writer),
        "once the readers are back, a read should route to a reader"
    );
}

/// The plugin skips an unreachable reader for a reachable one, instead of
/// failing the read or falling back to the writer.
#[tokio::test]
async fn a_read_skips_an_unreachable_reader() {
    let info = common::env_info();
    let Some((ctx, outage)) = setup_outage(&info, 3).await else {
        return;
    };
    let writer = ctx.util.writer_instance_id().await.expect("writer id");
    let readers: Vec<String> = all_instance_ids(&info)
        .into_iter()
        .filter(|id| !same_instance(id, &writer))
        .collect();
    let (reachable, unreachable) = readers.split_first().expect("at least two readers");
    let (_app, mut conn) = ctx
        .open_proxied(&outage, &proxied_instance_target(&info, &writer), PLUGINS)
        .await;

    for id in unreachable {
        outage
            .registry
            .disable_connectivity(id)
            .await
            .expect("disable reader");
    }

    let landed = ctx.try_read(&mut conn).await;
    outage.registry.enable_all_connectivity().await;
    let landed = landed.expect("the read should reach the remaining reader");
    assert!(
        same_instance(&landed, reachable),
        "the read should land on the only reachable reader '{reachable}', landed on '{landed}'"
    );
}

/// A write that cannot reach the writer returns an error instead of running on
/// the reader.
#[tokio::test]
async fn a_write_fails_when_all_instances_are_down() {
    let info = common::env_info();
    let Some((ctx, outage)) = setup_outage(&info, 2).await else {
        return;
    };
    let reader = ctx
        .util
        .random_reader_instance_id()
        .await
        .expect("reader id");
    let (_app, mut conn) = ctx
        .open_proxied(&outage, &proxied_instance_target(&info, &reader), PLUGINS)
        .await;

    outage.registry.disable_all_connectivity().await;
    let result = conn.execute(WRITE_SQL).await;
    outage.registry.enable_all_connectivity().await;

    assert!(
        result.is_err(),
        "a write with every instance unreachable should fail, but succeeded"
    );
}

// ===== Failover =====

/// After the writer fails over, writes reach the new writer and reads still
/// route to a reader.
#[tokio::test]
async fn routing_continues_after_writer_failover() {
    let info = common::env_info();
    if require_feature(&info, TestEnvironmentFeatures::FailoverSupported).skip_logged() {
        return;
    }
    let Some((ctx, outage)) = setup_outage(&info, 2).await else {
        return;
    };
    let writer = ctx.util.writer_instance_id().await.expect("writer id");
    let (_app, mut conn) = ctx
        .open_proxied(
            &outage,
            &proxied_instance_target(&info, &writer),
            PLUGINS_WITH_FAILOVER,
        )
        .await;
    ctx.read(&mut conn).await;
    ctx.write(&mut conn).await;

    ctx.util
        .crash_instance(&outage.registry, &writer)
        .await
        .expect("crash writer");
    let outcome = tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.execute(WRITE_SQL)).await;
    outage.registry.enable_all_connectivity().await;
    match outcome {
        Ok(Err(e)) => assert_eq!(classify(&e), FailoverKind::Success, "{e:?}"),
        Ok(Ok(())) => panic!("the write on the crashed writer should report failover"),
        Err(_) => panic!("the write timed out waiting for failover"),
    }

    let new_writer = ctx.write(&mut conn).await;
    assert!(
        aurora_util::verify_writer(&ctx.util, &new_writer).await,
        "after failover the write should reach the writer, landed on '{new_writer}'"
    );
    let reader = ctx.read(&mut conn).await;
    assert!(
        aurora_util::verify_reader(&ctx.util, &reader).await,
        "after failover a read should route to a reader, landed on '{reader}'"
    );
}

/// After the reader in use becomes unreachable and the connection fails over,
/// reads still route to a reader.
#[tokio::test]
async fn routing_continues_after_reader_failover() {
    let info = common::env_info();
    if require_feature(&info, TestEnvironmentFeatures::FailoverSupported).skip_logged() {
        return;
    }
    let Some((ctx, outage)) = setup_outage(&info, 3).await else {
        return;
    };
    let writer = ctx.util.writer_instance_id().await.expect("writer id");
    let (_app, mut conn) = ctx
        .open_proxied(
            &outage,
            &proxied_instance_target(&info, &writer),
            PLUGINS_WITH_FAILOVER,
        )
        .await;
    let reader = ctx.read(&mut conn).await;

    outage
        .registry
        .disable_connectivity(&reader)
        .await
        .expect("disable reader");
    let outcome = tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.execute("SELECT 1")).await;
    outage.registry.enable_all_connectivity().await;
    match outcome {
        Ok(Err(e)) => assert_eq!(classify(&e), FailoverKind::Success, "{e:?}"),
        Ok(Ok(())) => panic!("the read on the unreachable reader should report failover"),
        Err(_) => panic!("the read timed out waiting for failover"),
    }

    let after_write = ctx.write(&mut conn).await;
    assert!(
        aurora_util::verify_writer(&ctx.util, &after_write).await,
        "after failover the write should reach the writer, landed on '{after_write}'"
    );
    let after_read = ctx.read(&mut conn).await;
    assert!(
        aurora_util::verify_reader(&ctx.util, &after_read).await,
        "after failover a read should route to a reader, landed on '{after_read}'"
    );
}

/// A cached reader that becomes the writer is not reused for reads.
#[tokio::test]
async fn a_cached_reader_promoted_to_writer_is_not_reused_for_reads() {
    let info = common::env_info();
    if info.request.deployment != DatabaseEngineDeployment::Aurora {
        eprintln!("[skip] targeted failover needs Aurora");
        return;
    }
    if require_feature(&info, TestEnvironmentFeatures::FailoverSupported).skip_logged() {
        return;
    }
    let Some((ctx, outage)) = setup_outage(&info, 3).await else {
        return;
    };
    let writer = ctx.util.writer_instance_id().await.expect("writer id");
    let (_app, mut conn) = ctx
        .open_proxied(
            &outage,
            &proxied_instance_target(&info, &writer),
            PLUGINS_WITH_FAILOVER,
        )
        .await;
    let cached_reader = ctx.read(&mut conn).await;
    ctx.write(&mut conn).await;

    ctx.util
        .failover_cluster_to_target(Some(&cached_reader))
        .await
        .expect("request failover to the cached reader");
    assert!(
        aurora_util::verify_writer(&ctx.util, &cached_reader).await,
        "'{cached_reader}' did not become the writer"
    );

    // The old writer connection may report failover first. Only where the read
    // lands matters here.
    let landed = match conn.execute("SELECT 1").await {
        Ok(()) => ctx.instance_id(&mut conn).await,
        Err(e) if classify(&e) == FailoverKind::Success => ctx.read(&mut conn).await,
        Err(e) => panic!("read after failover: {e:?}"),
    };
    assert!(
        !same_instance(&landed, &cached_reader),
        "the read reused '{cached_reader}', which is now the writer"
    );
    assert!(
        aurora_util::verify_reader(&ctx.util, &landed).await,
        "the read should land on a reader, landed on '{landed}'"
    );
}
