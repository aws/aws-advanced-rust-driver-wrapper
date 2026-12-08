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

//! Aurora Global Database integration tests.
//!
//! Requires the `AURORA_GLOBAL` deployment; every test self-skips elsewhere
//! through [`require_global_database`].
//!
//! These tests connect to the real RDS endpoints rather than through Toxiproxy:
//! the proxied path strips `.proxied` before RDS classification, and these tests
//! assert on which region a hostname belongs to.
//!
//! Every connection pins `wrapper_dialect` to the global code, since the host
//! list provider is selected by the dialect.

mod common;

use std::time::{Duration, Instant};

use aws_rust_integration_tests::aurora_util::{GlobalAuroraTestUtility, InstanceRole};
use aws_rust_integration_tests::{
    DatabaseEngine, FAILOVER_HOME_REGION, FailoverKind, GdbRegion, Target, TestDriver,
    TestEnvironmentFeatures, TestEnvironmentInfo, allowed_drivers, gdb_conn_str, gdb_region_name,
    global_instance_host_patterns, instance_id_sql, require_feature, require_global_database,
};

use common::{TestApp, TestConn, TestError, VerifyingTls, classify};

/// The shared connection wrapper, bound to the verifying TLS connector: these
/// tests reach the real endpoints, whose certificates match their hostnames.
type GdbApp = TestApp<VerifyingTls>;
type GdbConn = TestConn<VerifyingTls>;
type GdbError = TestError;

/// A real cross-region failover takes minutes, and the RDS API lags the
/// election further.
const FAILOVER_QUERY_TIMEOUT: Duration = Duration::from_secs(310);
/// How long to wait for every instance in both regions to be healthy before a
/// test begins. The RDS API reports a new writer before failed-over instances
/// have finished rebooting.
const CLUSTER_READY_TIMEOUT: Duration = Duration::from_secs(180);
/// How long to keep retrying a connection the server refuses because it is still
/// starting up, and how long to wait between attempts.
const STARTING_UP_TIMEOUT: Duration = Duration::from_secs(120);
const STARTING_UP_POLL: Duration = Duration::from_secs(5);

// ===== Shared setup =====

/// Everything a global-database test needs once the guards pass.
struct GdbCtx {
    driver: TestDriver,
    engine: DatabaseEngine,
    util: GlobalAuroraTestUtility,
    /// The `global_cluster_instance_host_patterns` value for this environment: one
    /// template per region, built from the real endpoints.
    patterns: String,
    /// The instance-id query for this engine.
    sql: &'static str,
}

/// Apply the guards and build the context, or return `None` (logged) to skip.
async fn setup(info: &TestEnvironmentInfo) -> Option<GdbCtx> {
    if require_global_database(info).skip_logged() {
        return None;
    }
    let Some(driver) = allowed_drivers(info).first().copied() else {
        eprintln!("[skip] no driver enabled for this environment");
        return None;
    };
    log::info!("[gdb] running under driver {driver:?}");

    let patterns = global_instance_host_patterns(info).expect("build global host patterns");
    log::info!("[gdb] global_cluster_instance_host_patterns={patterns}");

    let util = GlobalAuroraTestUtility::new(info)
        .await
        .expect("build GlobalAuroraTestUtility");

    // Tests run serially in one binary and one fails the primary region over,
    // so a later test can otherwise begin against a half-recovered cluster.
    for region in GdbRegion::ALL {
        let regional = util.region(region);
        regional.wait_until_cluster_available().await;
        let instance_ids = common::region_instance_ids(info, region);
        if let Err(e) = regional
            .make_sure_instances_up(&instance_ids, CLUSTER_READY_TIMEOUT)
            .await
        {
            panic!("the {region:?} region was not healthy before the test started: {e}");
        }
    }

    Some(GdbCtx {
        driver,
        engine: info.request.engine,
        util,
        patterns,
        sql: instance_id_sql(info.request.engine, info.request.deployment)
            .expect("a global Aurora environment has an instance-id query"),
    })
}

/// Open a connection, surfacing the error rather than panicking: several tests
/// expect the connect itself to be refused. Retries only "starting up"
/// refusals, since an instance accepts TCP before it has finished recovery and
/// the readiness wait in `setup` cannot see past the RDS API.
async fn try_open(
    ctx: &GdbCtx,
    target: &Target,
    patterns: Option<&str>,
    plugins: &str,
    extra: &[(&str, &str)],
) -> (GdbApp, Result<GdbConn, GdbError>) {
    let conn_str = gdb_conn_str(ctx.driver, target, ctx.engine, patterns, plugins, extra);
    let deadline = Instant::now() + STARTING_UP_TIMEOUT;

    loop {
        let app = GdbApp::verifying(ctx.driver);
        let result = app.connect(&conn_str).await;

        let still_starting = matches!(&result, Err(e) if is_starting_up(e));
        if !still_starting || Instant::now() >= deadline {
            return (app, result);
        }

        log::info!("[gdb] the server is still starting up; retrying the connection");
        tokio::time::sleep(STARTING_UP_POLL).await;
    }
}

/// Whether the server refused because it has not finished recovering.
///
/// Matched against the whole cause chain: the driver's own `Display` does not
/// carry the server's message. Postgres has several wordings for "not ready",
/// and a switchover can produce any of them. A refused connection counts as
/// well: those wordings all require a server to answer, and earlier in an
/// instance's recovery there is no listener to answer at all.
fn is_starting_up(e: &GdbError) -> bool {
    const NOT_READY: [&str; 5] = [
        "the database system is starting up",
        "the database system is in recovery mode",
        "the database system is not yet accepting connections",
        "the database system is shutting down",
        "Connection refused",
    ];
    let described = e.describe();
    NOT_READY.iter().any(|message| described.contains(message))
}

/// Open a connection and run the instance-id query, returning where it landed.
///
/// Both steps, because a refused region restriction can surface either at
/// connect or on first use.
async fn open_and_locate(
    ctx: &GdbCtx,
    target: &Target,
    patterns: Option<&str>,
    plugins: &str,
    extra: &[(&str, &str)],
) -> Result<String, GdbError> {
    let (_app, result) = try_open(ctx, target, patterns, plugins, extra).await;
    let mut conn = result?;
    conn.fetch_instance_id(ctx.sql).await
}

/// The first instance endpoint of one region, by its real address.
fn region_instance_target(info: &TestEnvironmentInfo, region: GdbRegion) -> Target {
    let db = match region {
        GdbRegion::Primary => &info.database_info,
        GdbRegion::Secondary => info
            .secondary_database_info
            .as_ref()
            .expect("secondaryDatabaseInfo for a global environment"),
    };
    let instance = db
        .instances
        .first()
        .expect("at least one instance per region");
    Target::from_gdb_instance(info, region, &instance.instance_id, false).expect("instance target")
}

// ===== Topology and endpoint resolution =====

/// Connecting through either region's instance endpoint lands on an instance of
/// that region: both regions are reachable from where the tests run, and the
/// per-region host templates address the right region.
#[tokio::test]
async fn each_region_resolves_to_its_own_instances() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };

    for region in GdbRegion::ALL {
        let target = region_instance_target(&info, region);
        let landed = open_and_locate(&ctx, &target, Some(&ctx.patterns), "", &[])
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "connect to {:?} region endpoint {}: {}",
                    region,
                    target.host,
                    e.describe()
                )
            });

        let actual = ctx.util.region_of_instance(&landed).await;
        assert_eq!(
            actual,
            Some(region),
            "connecting to the {:?} region endpoint {} landed on '{landed}', which the RDS API \
             places in {:?}",
            region,
            target.host,
            actual
        );
        log::info!(
            "[gdb] {} ({}) -> {landed}",
            gdb_region_name(&info, region).unwrap_or("?"),
            target.host
        );
    }
}

/// The secondary region holds no writer.
///
/// Asked of the RDS API rather than the environment description, which is a
/// provisioning-time snapshot a switchover would invalidate.
#[tokio::test]
async fn the_secondary_region_holds_only_readers() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };

    let secondary = info
        .secondary_database_info
        .as_ref()
        .expect("secondaryDatabaseInfo");
    for instance in &secondary.instances {
        let role = ctx
            .util
            .instance_role(&instance.instance_id)
            .await
            .unwrap_or_else(|e| panic!("role of '{}': {e}", instance.instance_id));
        assert_eq!(
            role,
            InstanceRole::Reader,
            "'{}' in the secondary region reports {role:?}; this environment's primary region is \
             not where it claims to be",
            instance.instance_id
        );
    }
}

// ===== Configuration validation =====

/// Omitting `global_cluster_instance_host_patterns` must fail the connection.
///
/// Each member cluster has its own DNS token, so unlike a single-region cluster
/// there is nothing to infer a template from.
#[tokio::test]
async fn omitting_the_host_patterns_is_refused() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };

    let target = region_instance_target(&info, GdbRegion::Primary);
    let err = open_and_locate(&ctx, &target, None, "", &[])
        .await
        .expect_err("a global dialect without host patterns must not connect");

    let message = err.to_string();
    assert!(
        message.contains("global_cluster_instance_host_patterns"),
        "the error should name the missing property so the fix is obvious, got: {message}"
    );
}

// ===== The global cluster endpoint =====

/// The global database's own endpoint serves a connection and resolves topology,
/// despite carrying no region in its DNS name.
///
/// Skips when the engine version published no global endpoint.
#[tokio::test]
async fn the_global_cluster_endpoint_serves_a_connection() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    let Some(target) =
        Target::from_global_cluster_endpoint(&info).expect("build the global endpoint target")
    else {
        eprintln!("[skip] this engine version published no global cluster endpoint");
        return;
    };
    let home = gdb_region_name(&info, GdbRegion::Primary).expect("primary region name");

    let landed = open_and_locate(
        &ctx,
        &target,
        Some(&ctx.patterns),
        "gdb_failover",
        &[(FAILOVER_HOME_REGION, home)],
    )
    .await
    .unwrap_or_else(|e| {
        panic!(
            "connect through the global endpoint {}: {}",
            target.host,
            e.describe()
        )
    });

    // Asked of the RDS API rather than assumed: the global endpoint resolves to
    // whichever region holds the writer, which a switchover moves.
    let writer_region = ctx
        .util
        .global_primary_region()
        .await
        .expect("which region holds the writer");
    assert_eq!(
        ctx.util.region_of_instance(&landed).await,
        writer_region,
        "the global endpoint {} landed on '{landed}', which is not in the region holding the \
         writer",
        target.host
    );
}

/// The global endpoint is the one kind a region cannot be read from — its DNS
/// name carries `global` where a region would be — so omitting
/// `failover_home_region` is refused rather than guessed at.
#[tokio::test]
async fn the_global_cluster_endpoint_requires_an_explicit_home_region() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    let Some(target) =
        Target::from_global_cluster_endpoint(&info).expect("build the global endpoint target")
    else {
        eprintln!("[skip] this engine version published no global cluster endpoint");
        return;
    };

    let err = open_and_locate(&ctx, &target, Some(&ctx.patterns), "gdb_failover", &[])
        .await
        .expect_err("a global endpoint without a home region must not connect");

    let message = err.describe();
    assert!(
        message.contains("does not carry one"),
        "the error should say the endpoint carries no region, got: {message}"
    );
}

/// A restriction naming only a region the database does not span still serves
/// the host that was dialled: the connect-string host is exempt on purpose, and
/// the restriction governs only what is *discovered* — node monitoring, the
/// published host list, and failover candidates.
#[tokio::test]
async fn accessible_regions_naming_an_unrelated_region_still_serves_the_connect_host() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };

    // A region no test environment is built in.
    const UNRELATED_REGION: &str = "eu-west-1";

    let dialled = info
        .database_info
        .instances
        .first()
        .expect("at least one instance in the primary region")
        .instance_id
        .clone();

    let target = region_instance_target(&info, GdbRegion::Primary);
    let landed = open_and_locate(
        &ctx,
        &target,
        Some(&ctx.patterns),
        "",
        &[("gdb_accessible_regions", UNRELATED_REGION)],
    )
    .await
    .unwrap_or_else(|e| {
        panic!(
            "the connection string host is exempt from the region restriction, so this \
             should still connect, got: {}",
            e.describe()
        )
    });

    assert_eq!(
        landed, dialled,
        "with only {UNRELATED_REGION} reachable there is no discovered host to move to, \
         so the connection must stay on the host it dialled"
    );
}

/// Listing every region the database spans is equivalent to no restriction.
///
/// The two take different paths: an unset value short-circuits the filter, a
/// full list runs it.
#[tokio::test]
async fn accessible_regions_listing_every_region_connects_normally() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };

    let all_regions = GdbRegion::ALL
        .iter()
        .map(|r| gdb_region_name(&info, *r).expect("region name"))
        .collect::<Vec<_>>()
        .join(",");

    let target = region_instance_target(&info, GdbRegion::Primary);
    let landed = open_and_locate(
        &ctx,
        &target,
        Some(&ctx.patterns),
        "",
        &[("gdb_accessible_regions", &all_regions)],
    )
    .await
    .unwrap_or_else(|e| {
        panic!(
            "a restriction listing every region must connect: {}",
            e.describe()
        )
    });

    assert_eq!(
        ctx.util.region_of_instance(&landed).await,
        Some(GdbRegion::Primary),
        "expected to stay on the primary-region endpoint, landed on '{landed}'"
    );
}

/// An application restricted to the region it runs in must work normally.
///
/// The realistic deployment; a restriction that broke ordinary operation would
/// be unusable.
#[tokio::test]
async fn accessible_regions_limited_to_the_connect_region_connects_normally() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };

    let region = GdbRegion::Secondary;
    let region_name = gdb_region_name(&info, region).expect("secondary region name");
    let target = region_instance_target(&info, region);

    let landed = open_and_locate(
        &ctx,
        &target,
        Some(&ctx.patterns),
        "",
        &[("gdb_accessible_regions", region_name)],
    )
    .await
    .unwrap_or_else(|e| {
        panic!(
            "a connection restricted to its own region must work: {}",
            e.describe()
        )
    });

    assert_eq!(
        ctx.util.region_of_instance(&landed).await,
        Some(region),
        "a connection restricted to {region_name} landed on '{landed}', which is not in it"
    );
}

// ===== Failover on a global cluster =====

/// A real failover of the primary region's cluster keeps a writer connection in
/// the primary region. This drives the ordinary `failover` plugin over a host
/// list that now spans two regions, so `strict_writer` must still land on the
/// writer rather than a secondary-region reader that cannot accept writes.
#[tokio::test]
async fn writer_failover_stays_in_the_primary_region() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    if require_feature(&info, TestEnvironmentFeatures::FailoverSupported).skip_logged() {
        return;
    }

    let primary = ctx.util.region(GdbRegion::Primary);
    let original_writer = primary.writer_instance_id().await.expect("writer id");
    let target = Target::from_gdb_instance(&info, GdbRegion::Primary, &original_writer, false)
        .expect("writer instance target");

    let (_app, result) = try_open(&ctx, &target, Some(&ctx.patterns), "failover", &[]).await;
    let mut conn =
        result.unwrap_or_else(|e| panic!("connect to the primary writer: {}", e.describe()));
    conn.fetch_instance_id(ctx.sql)
        .await
        .unwrap_or_else(|e| panic!("baseline query: {}", e.describe()));

    // A real regional failover: these tests use the real endpoints, so there is
    // no proxy to cut.
    primary
        .failover_and_wait_until_writer_changed()
        .await
        .expect("fail the primary region's cluster over");

    let outcome =
        tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.fetch_instance_id(ctx.sql)).await;
    match outcome {
        Ok(Ok(landed)) => panic!(
            "the query succeeded on '{landed}' without reporting failover; the plugin should \
             have surfaced a failover outcome first"
        ),
        Err(_elapsed) => panic!("the query never completed; expected a failover outcome"),
        Ok(Err(e)) => assert_eq!(
            classify(&e),
            FailoverKind::Success,
            "unexpected failover outcome: {}",
            e.describe()
        ),
    }

    let landed = conn.fetch_instance_id(ctx.sql).await.unwrap_or_else(|e| {
        panic!(
            "instance-id query on the failed-over connection: {}",
            e.describe()
        )
    });

    assert!(
        !landed.eq_ignore_ascii_case(&original_writer),
        "failover stayed on the old writer '{original_writer}'"
    );
    let expected = [(GdbRegion::Primary, InstanceRole::Writer)];
    let (region, role) = ctx
        .util
        .locate_instance_settled(&landed, &expected)
        .await
        .unwrap_or_else(|e| panic!("locate '{landed}': {e}"));
    assert_eq!(
        (region, role),
        (GdbRegion::Primary, InstanceRole::Writer),
        "strict_writer failover landed on '{landed}' ({region:?}, {role:?}); a writer connection \
         must end up on the primary region's writer, never on a secondary-region reader"
    );
    log::info!("[gdb] writer {original_writer} -> {landed}");
}

/// A real failover of the primary region's cluster, entered through the global
/// endpoint instead of an instance endpoint.
///
/// The mode properties are deliberately left unset: a global writer cluster
/// endpoint resolves to `strict_writer` on its own, so this covers that default
/// as well as the failover. `failover_home_region` is still required, because the
/// endpoint carries no region to infer one from.
#[tokio::test]
async fn failover_through_the_global_cluster_endpoint_lands_on_the_new_writer() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    if require_feature(&info, TestEnvironmentFeatures::FailoverSupported).skip_logged() {
        return;
    }
    let Some(target) =
        Target::from_global_cluster_endpoint(&info).expect("build the global endpoint target")
    else {
        eprintln!("[skip] this engine version published no global cluster endpoint");
        return;
    };
    let home = gdb_region_name(&info, GdbRegion::Primary).expect("primary region name");

    let (_app, result) = try_open(
        &ctx,
        &target,
        Some(&ctx.patterns),
        "gdb_failover",
        &[(FAILOVER_HOME_REGION, home)],
    )
    .await;
    let mut conn = result.unwrap_or_else(|e| {
        panic!(
            "connect through the global endpoint {}: {}",
            target.host,
            e.describe()
        )
    });
    // The host the endpoint actually resolved to, rather than the writer the RDS
    // API reports: it is what this connection has to move off.
    let before = conn
        .fetch_instance_id(ctx.sql)
        .await
        .unwrap_or_else(|e| panic!("baseline query: {}", e.describe()));

    ctx.util
        .region(GdbRegion::Primary)
        .failover_and_wait_until_writer_changed()
        .await
        .expect("fail the primary region's cluster over");

    let outcome =
        tokio::time::timeout(FAILOVER_QUERY_TIMEOUT, conn.fetch_instance_id(ctx.sql)).await;
    match outcome {
        Ok(Ok(landed)) => panic!(
            "the query succeeded on '{landed}' without reporting failover; the plugin should \
             have surfaced a failover outcome first"
        ),
        Err(_elapsed) => panic!("the query never completed; expected a failover outcome"),
        Ok(Err(e)) => assert_eq!(
            classify(&e),
            FailoverKind::Success,
            "unexpected failover outcome: {}",
            e.describe()
        ),
    }

    let landed = conn.fetch_instance_id(ctx.sql).await.unwrap_or_else(|e| {
        panic!(
            "instance-id query on the failed-over connection: {}",
            e.describe()
        )
    });

    assert!(
        !landed.eq_ignore_ascii_case(&before),
        "failover stayed on '{before}', the host the global endpoint first resolved to"
    );
    let expected = [(GdbRegion::Primary, InstanceRole::Writer)];
    let (region, role) = ctx
        .util
        .locate_instance_settled(&landed, &expected)
        .await
        .unwrap_or_else(|e| panic!("locate '{landed}': {e}"));
    assert_eq!(
        (region, role),
        (GdbRegion::Primary, InstanceRole::Writer),
        "a connection opened through the global endpoint failed over to '{landed}' \
         ({region:?}, {role:?}); the endpoint's own strict_writer default must land on the new \
         writer"
    );
    log::info!("[gdb] global endpoint {before} -> {landed}");
}
