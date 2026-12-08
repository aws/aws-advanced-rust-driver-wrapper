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

//! Failover across a planned cross-region switchover of an Aurora global
//! database.
//!
//! This reaches what the proxied suite in `gdb_failover.rs` cannot. A switchover
//! moves the writer across the home-region boundary, so which mode property
//! governs changes mid-connection, and `strict_writer`'s correct landing becomes
//! a host in another region. It also flips a host's role while leaving it
//! reachable, which is a different topology-refresh path from a dead host.
//!
//! Both transitions run inside one test with all sixteen scenarios' connections
//! open and driven concurrently: a switchover takes minutes, and the second
//! transition is what restores the environment, so it must run even when the
//! first phase fails.
//!
//! Real endpoints, no Toxiproxy — the trigger is the RDS control plane.

mod common;

use std::time::Duration;

use aws_rust_integration_tests::aurora_util::GlobalAuroraTestUtility;
use aws_rust_integration_tests::{
    ACTIVE_HOME_FAILOVER_MODE, DatabaseEngine, FAILOVER_HOME_REGION, GdbFailoverMode, GdbRegion,
    INACTIVE_HOME_FAILOVER_MODE, Target, TestDriver, TestEnvironmentFeatures, TestEnvironmentInfo,
    allowed_drivers, gdb_conn_str, gdb_region_name, global_instance_host_patterns, instance_id_sql,
    require_feature, require_global_database,
};

use common::{TerminalOutcome, TestApp, TestConn, VerifyingTls};

/// The shared connection wrapper, bound to the **verifying** TLS connector:
/// these tests reach the real endpoints, whose certificates match their
/// hostnames.
type SwApp = TestApp<VerifyingTls>;
type SwConn = TestConn<VerifyingTls>;

/// The plugin chain under test. `initial_connection` is in it for
/// `wait_for_initial_topology_ms`, which only that plugin reads: a connection whose
/// host list has not yet reached the second region has nowhere legal to land,
/// and would fail for a reason that is not the one under test.
const PLUGINS: &str = "initial_connection,gdb_failover";

/// The region the application calls home, for every scenario in the file.
///
/// Fixed, so that the writer is what moves: the first transition takes it out of
/// home and the second brings it back, giving both mode properties a turn.
const HOME: GdbRegion = GdbRegion::Primary;

/// How long a connection may keep answering normally before it is reported as
/// having never noticed the switchover. Generous because this is not an outage:
/// writes are quiesced and the target region catches up before the roles swap,
/// so a connection can legitimately keep serving for minutes.
const TRANSITION_DETECT_BUDGET: Duration = Duration::from_secs(1200);
/// Outer guard on one connection's whole drive. Must exceed
/// [`TRANSITION_DETECT_BUDGET`] plus the `failover_timeout_ms` in effect (the
/// 300s default, since no scenario overrides it), or it fires first and the
/// scenario reports a timeout instead of the plugin's own outcome.
const TRANSITION_DRIVE_GUARD: Duration = Duration::from_secs(1800);
/// How long to wait for every instance in both regions to report healthy before
/// starting.
const CLUSTER_READY_TIMEOUT: Duration = Duration::from_secs(300);
/// Table for the open-transaction scenario. Created on the writer that exists
/// before the second transition, dropped best-effort at the end.
const TXN_TABLE: &str = "gdb_switchover_txn";

// ===== Scenarios =====

/// What a scenario's connection is supposed to report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expected {
    /// Failover succeeds, landing somewhere the mode permits.
    LandsPerMode,
    /// Failover reports failure: the configuration left nowhere legal to go.
    Failed,
    /// An open transaction, whose outcome must be reported as unknown before the
    /// connection recovers onto a permitted host.
    TransactionUnknown,
}

/// One connection's configuration and expectation, all driven through a single
/// shared transition.
struct Scenario {
    id: &'static str,
    description: &'static str,
    /// The mode placed on whichever property governs the landing, i.e. the one
    /// in force *after* the transition.
    mode: GdbFailoverMode,
    /// Restrict the connection to the home region with `gdb_accessible_regions`.
    home_only: bool,
    expected: Expected,
}

/// A planned transition of the global writer, and the scenarios riding on it.
struct Transition {
    label: &'static str,
    /// Where the writer is before the transition. Every connection is opened
    /// through this region's writer.
    from: GdbRegion,
    /// Where the writer ends up, which is also the `writer_region` every
    /// permitted-landing set is computed against.
    to: GdbRegion,
    scenarios: Vec<Scenario>,
}

/// Scenarios for the writer *leaving* the home region.
///
/// Afterwards the home region holds only readers, so `inactive_home_failover_mode`
/// governs every landing here.
fn out_of_home_scenarios() -> Vec<Scenario> {
    vec![
        Scenario {
            id: "A1",
            description: "strict_writer follows the writer out of the home region",
            mode: GdbFailoverMode::StrictWriter,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        Scenario {
            id: "A2",
            description: "strict_home_reader stays on a reader in the home region",
            mode: GdbFailoverMode::StrictHomeReader,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        Scenario {
            id: "A3",
            description: "strict_out_of_home_reader takes a reader in the other region",
            mode: GdbFailoverMode::StrictOutOfHomeReader,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        Scenario {
            id: "A4",
            description: "strict_any_reader takes a reader in either region, never the writer",
            mode: GdbFailoverMode::StrictAnyReader,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        Scenario {
            id: "A5",
            description: "home_reader_or_writer keeps reads in the home region",
            mode: GdbFailoverMode::HomeReaderOrWriter,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        Scenario {
            id: "A6",
            description: "out_of_home_reader_or_writer keeps reads out of the home region",
            mode: GdbFailoverMode::OutOfHomeReaderOrWriter,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        Scenario {
            id: "A7",
            description: "any_reader_or_writer accepts any host in either region",
            mode: GdbFailoverMode::AnyReaderOrWriter,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        // Individually reasonable, jointly impossible: the connection insists on
        // the writer and is forbidden from the region the writer moved to.
        Scenario {
            id: "A8",
            description: "restricted to the home region, strict_writer has nowhere to go",
            mode: GdbFailoverMode::StrictWriter,
            home_only: true,
            expected: Expected::Failed,
        },
    ]
}

/// Scenarios for the writer *returning* to the home region.
///
/// `active_home_failover_mode` now governs every landing, and the two "home" modes
/// mean the opposite of what they meant above.
fn in_home_scenarios() -> Vec<Scenario> {
    vec![
        Scenario {
            id: "B1",
            description: "strict_writer follows the writer back into the home region",
            mode: GdbFailoverMode::StrictWriter,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        Scenario {
            id: "B2",
            description: "strict_home_reader takes a reader in the home region",
            mode: GdbFailoverMode::StrictHomeReader,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        Scenario {
            id: "B3",
            description: "strict_out_of_home_reader takes a reader in the other region",
            mode: GdbFailoverMode::StrictOutOfHomeReader,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        Scenario {
            id: "B4",
            description: "strict_any_reader takes a reader in either region, never the writer",
            mode: GdbFailoverMode::StrictAnyReader,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        Scenario {
            id: "B5",
            description: "home_reader_or_writer takes the writer or a home-region reader",
            mode: GdbFailoverMode::HomeReaderOrWriter,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        Scenario {
            id: "B6",
            description: "out_of_home_reader_or_writer takes the writer or an out-of-home reader",
            mode: GdbFailoverMode::OutOfHomeReaderOrWriter,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        Scenario {
            id: "B7",
            description: "any_reader_or_writer accepts any host in either region",
            mode: GdbFailoverMode::AnyReaderOrWriter,
            home_only: false,
            expected: Expected::LandsPerMode,
        },
        // An uncommitted transaction cannot survive the writer moving region, and
        // reporting success would claim writes landed when they did not.
        Scenario {
            id: "B-txn",
            description: "an open transaction is reported as unknown, not committed",
            mode: GdbFailoverMode::StrictWriter,
            home_only: false,
            expected: Expected::TransactionUnknown,
        },
    ]
}

// ===== Shared setup =====

/// Everything a transition needs once the guards pass.
struct SwCtx {
    driver: TestDriver,
    engine: DatabaseEngine,
    util: GlobalAuroraTestUtility,
    /// The `global_cluster_instance_host_patterns` value: one template per region,
    /// built from the real endpoints.
    patterns: String,
    /// The instance-id query for this engine.
    sql: &'static str,
}

/// Apply the guards, make both regions healthy, and put the writer at home.
async fn setup(info: &TestEnvironmentInfo) -> Option<SwCtx> {
    if require_global_database(info).skip_logged() {
        return None;
    }
    if require_feature(info, TestEnvironmentFeatures::FailoverSupported).skip_logged() {
        return None;
    }
    let Some(driver) = allowed_drivers(info).first().copied() else {
        eprintln!("[skip] no driver enabled for this environment");
        return None;
    };
    log::info!("[gdb-switchover] running under driver {driver:?}");

    let patterns = global_instance_host_patterns(info).expect("build global host patterns");
    log::info!("[gdb-switchover] global_cluster_instance_host_patterns={patterns}");

    let util = GlobalAuroraTestUtility::new(info)
        .await
        .expect("build GlobalAuroraTestUtility");

    for region in GdbRegion::ALL {
        let ids = common::region_instance_ids(info, region);
        let regional = util.region(region);
        regional.wait_until_cluster_available().await;
        if let Err(e) = regional
            .make_sure_instances_up(&ids, CLUSTER_READY_TIMEOUT)
            .await
        {
            panic!("the {region:?} region was not healthy before the test started: {e}");
        }
    }

    // Start with the writer at home: every expectation below assumes it, and a
    // previous run whose failback did not complete leaves it on the other side.
    match util.global_primary_region().await {
        Ok(Some(region)) if region == HOME => {}
        Ok(elsewhere) => {
            log::warn!(
                "[gdb-switchover] the writer is in {elsewhere:?}, not the home region; moving it \
                 back before starting"
            );
            util.switchover_to(HOME)
                .await
                .expect("return the writer to the home region before starting");
        }
        Err(e) => panic!("could not determine which region holds the writer: {e}"),
    }

    Some(SwCtx {
        driver,
        engine: info.request.engine,
        util,
        patterns,
        sql: instance_id_sql(info.request.engine, info.request.deployment)
            .expect("a global Aurora environment has an instance-id query"),
    })
}

/// The properties for one scenario. Both mode properties are set: a transition
/// crosses from one being in force to the other, so setting just one leaves the
/// connection unconfigured for half its run. The mode under test goes on the
/// governing property; the other is pinned to `strict_writer` as a known value.
fn scenario_props<'a>(
    home_region: &'a str,
    writer_lands_at_home: bool,
    scenario: &Scenario,
) -> Vec<(&'a str, &'a str)> {
    let (governing, pinned) = if writer_lands_at_home {
        (ACTIVE_HOME_FAILOVER_MODE, INACTIVE_HOME_FAILOVER_MODE)
    } else {
        (INACTIVE_HOME_FAILOVER_MODE, ACTIVE_HOME_FAILOVER_MODE)
    };
    let mut props = vec![
        (FAILOVER_HOME_REGION, home_region),
        (governing, scenario.mode.as_str()),
        (pinned, GdbFailoverMode::StrictWriter.as_str()),
    ];
    if scenario.home_only {
        props.push(("gdb_accessible_regions", home_region));
    }
    // `failover_timeout_ms` is deliberately left at its default; a switchover was
    // observed to settle in about two minutes, well inside 300s. Do not raise it
    // to clear a "budget was spent before any host could be attempted" failure:
    // the budget went elsewhere before the attempts, so more only delays it.
    props
}

/// One scenario's connection, handed to a task for the duration of a transition.
struct Driving {
    id: &'static str,
    description: &'static str,
    mode: GdbFailoverMode,
    expected: Expected,
    handle: tokio::task::JoinHandle<TerminalOutcome>,
}

/// Open a connection for one scenario and run a baseline query, so a later
/// failure is known to be the transition rather than a connection that never
/// worked.
async fn open_scenario(
    ctx: &SwCtx,
    target: &Target,
    props: &[(&str, &str)],
) -> Result<(SwApp, SwConn), String> {
    let conn_str = gdb_conn_str(
        ctx.driver,
        target,
        ctx.engine,
        Some(&ctx.patterns),
        PLUGINS,
        props,
    );
    let app = SwApp::verifying(ctx.driver);
    let mut conn = app
        .connect(&conn_str)
        .await
        .map_err(|e| format!("connect through {} failed: {e}", target.host))?;
    conn.fetch_instance_id(ctx.sql)
        .await
        .map_err(|e| format!("baseline query failed: {e}"))?;
    Ok((app, conn))
}

/// Open the transaction the `TransactionUnknown` scenario needs, on the writer
/// that exists now.
async fn begin_transaction(conn: &mut SwConn) -> Result<(), String> {
    for sql in [
        format!("DROP TABLE IF EXISTS {TXN_TABLE}"),
        format!("CREATE TABLE {TXN_TABLE} (id INT PRIMARY KEY)"),
        "BEGIN".to_string(),
        format!("INSERT INTO {TXN_TABLE} VALUES (1)"),
    ] {
        conn.execute(&sql)
            .await
            .map_err(|e| format!("preparing the open transaction failed on `{sql}`: {e}"))?;
    }
    Ok(())
}

/// Hand a connection to its own task, which uses it until it reports a terminal
/// outcome. One task per connection because they share a single transition:
/// driven sequentially, only the first would observe it in flight. The app moves
/// in because the connection holds cloned service handles from it.
fn spawn_drive(
    app: SwApp,
    mut conn: SwConn,
    sql: &'static str,
) -> tokio::task::JoinHandle<TerminalOutcome> {
    tokio::spawn(async move {
        let _app = app;
        match tokio::time::timeout(
            TRANSITION_DRIVE_GUARD,
            common::drive_until_terminal(&mut conn, sql, TRANSITION_DETECT_BUDGET),
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(_elapsed) => TerminalOutcome::Other(format!(
                "the connection neither failed over nor recovered within \
                 {TRANSITION_DRIVE_GUARD:?}"
            )),
        }
    })
}

/// Perform one transition with every scenario's connection in flight, then
/// record each scenario's verdict in `failures`. Appends rather than asserting:
/// the caller's second transition restores the environment and must run even
/// when this one disagreed.
async fn run_transition(
    ctx: &SwCtx,
    info: &TestEnvironmentInfo,
    transition: &Transition,
    home_region: &str,
    failures: &mut Vec<String>,
) {
    let label = transition.label;
    let writer_lands_at_home = transition.to == HOME;

    let source_writer = match ctx.util.region(transition.from).writer_instance_id().await {
        Ok(id) => id,
        Err(e) => {
            failures.push(format!(
                "{label}: could not find the writer in the {:?} region, so no connection could be \
                 opened: {e}",
                transition.from
            ));
            return;
        }
    };
    let target = match Target::from_gdb_instance(info, transition.from, &source_writer, false) {
        Ok(target) => target,
        Err(e) => {
            failures.push(format!(
                "{label}: no endpoint published for the writer '{source_writer}': {e}"
            ));
            return;
        }
    };
    log::info!(
        "[gdb-switchover] {label}: connecting {} scenarios through {source_writer} ({:?}), then \
         moving the writer to {:?}",
        transition.scenarios.len(),
        transition.from,
        transition.to
    );

    // Every connection is opened and made ready BEFORE the transition starts, so
    // each one is on a known host and has already discovered both regions.
    let mut driving: Vec<Driving> = Vec::new();
    for scenario in &transition.scenarios {
        let props = scenario_props(home_region, writer_lands_at_home, scenario);
        let (app, mut conn) = match open_scenario(ctx, &target, &props).await {
            Ok(pair) => pair,
            Err(message) => {
                failures.push(format!("{} ({label}): {message}", scenario.id));
                continue;
            }
        };
        if scenario.expected == Expected::TransactionUnknown
            && let Err(message) = begin_transaction(&mut conn).await
        {
            failures.push(format!("{} ({label}): {message}", scenario.id));
            continue;
        }
        driving.push(Driving {
            id: scenario.id,
            description: scenario.description,
            mode: scenario.mode,
            expected: scenario.expected,
            handle: spawn_drive(app, conn, ctx.sql),
        });
    }

    // The single transition every connection is waiting on.
    let switchover = ctx.util.switchover_to(transition.to).await;

    let mut outcomes = Vec::with_capacity(driving.len());
    for d in driving {
        let outcome = d.handle.await.unwrap_or_else(|e| {
            TerminalOutcome::Other(format!("the driving task did not finish: {e}"))
        });
        outcomes.push((d.id, d.description, d.mode, d.expected, outcome));
    }

    // Reported after the connections are collected: a switchover that never
    // completed explains every outcome, which is worth recording first.
    if let Err(e) = switchover {
        failures.push(format!(
            "{label}: the switchover to the {:?} region did not complete, so every scenario below \
             was measured against a writer that never moved: {e}",
            transition.to
        ));
    }

    for (id, description, mode, expected, outcome) in outcomes {
        let landed = match (expected, outcome) {
            (
                Expected::LandsPerMode,
                TerminalOutcome::Succeeded {
                    landed: Some(landed),
                },
            ) => landed,
            (
                Expected::TransactionUnknown,
                TerminalOutcome::TransactionUnknown {
                    landed: Some(landed),
                },
            ) => landed,
            (Expected::Failed, TerminalOutcome::Failed { message }) => {
                // Matched on message so that an expired budget or a bare
                // missing-writer report does not pass as the restriction biting.
                const OUT_OF_REACH: [&str; 2] = [
                    "is not in a region this application can reach",
                    "which excludes any region the writer may have moved to",
                ];
                if !OUT_OF_REACH.iter().any(|cause| message.contains(cause)) {
                    failures.push(format!(
                        "{id} ({description}) [{label}]: failover failed, but not because the \
                         new writer was out of reach: {message}"
                    ));
                }
                continue;
            }
            (expected, outcome) => {
                failures.push(format!(
                    "{id} ({description}) [{label}]: expected {expected:?}, got {outcome:?}"
                ));
                continue;
            }
        };
        if let Err(message) =
            common::check_landing(&ctx.util, mode, HOME, transition.to, &landed).await
        {
            failures.push(format!("{id} ({description}) [{label}]: {message}"));
        } else {
            log::info!("[gdb-switchover] {id} landed on {landed}");
        }
    }
}

/// Drop the open-transaction scenario's table, wherever the writer ended up.
/// Best-effort: a leftover table is noise, not a failure.
async fn drop_txn_table(ctx: &SwCtx, info: &TestEnvironmentInfo) {
    let writer = match ctx.util.region(HOME).writer_instance_id().await {
        Ok(id) => id,
        Err(e) => {
            log::warn!("[gdb-switchover] skipping table cleanup, no writer at home: {e}");
            return;
        }
    };
    let Ok(target) = Target::from_gdb_instance(info, HOME, &writer, false) else {
        log::warn!("[gdb-switchover] skipping table cleanup, no endpoint for '{writer}'");
        return;
    };
    // No failover plugin in the chain: this is cleanup, and a plugin reacting to
    // a cluster still settling would turn a tidy-up into a failure.
    let conn_str = gdb_conn_str(
        ctx.driver,
        &target,
        ctx.engine,
        Some(&ctx.patterns),
        "",
        &[],
    );
    let app = SwApp::verifying(ctx.driver);
    match app.connect(&conn_str).await {
        Ok(mut conn) => {
            if let Err(e) = conn
                .execute(&format!("DROP TABLE IF EXISTS {TXN_TABLE}"))
                .await
            {
                log::warn!("[gdb-switchover] could not drop {TXN_TABLE}: {e}");
            }
        }
        Err(e) => log::warn!("[gdb-switchover] could not connect to clean up {TXN_TABLE}: {e}"),
    }
}

// ===== The test =====

/// Every failover mode, resolved across a planned switchover out of the home
/// region and a planned failback into it. One test because the failback both
/// completes the coverage and restores the environment, so it must run even when
/// the first half disagreed; verdicts are collected and asserted once at the end.
#[tokio::test]
async fn planned_transitions_resolve_every_failover_mode() {
    let info = common::env_info();
    let Some(ctx) = setup(&info).await else {
        return;
    };
    let home_region = gdb_region_name(&info, HOME).expect("home region name");
    let away = HOME.other();

    let mut failures = Vec::new();

    run_transition(
        &ctx,
        &info,
        &Transition {
            label: "switchover out of the home region",
            from: HOME,
            to: away,
            scenarios: out_of_home_scenarios(),
        },
        home_region,
        &mut failures,
    )
    .await;

    run_transition(
        &ctx,
        &info,
        &Transition {
            label: "failback into the home region",
            from: away,
            to: HOME,
            scenarios: in_home_scenarios(),
        },
        home_region,
        &mut failures,
    )
    .await;

    drop_txn_table(&ctx, &info).await;

    // Said loudly and separately, because it is the one failure that outlives
    // this run: the next one would start with the writer on the wrong side.
    match ctx.util.global_primary_region().await {
        Ok(Some(region)) if region == HOME => {}
        Ok(elsewhere) => failures.push(format!(
            "the writer is in {elsewhere:?} rather than back in the home region; this environment \
             is left switched over and the next run will have to move it back"
        )),
        Err(e) => failures.push(format!(
            "could not confirm the writer returned to the home region: {e}"
        )),
    }

    assert!(
        failures.is_empty(),
        "{} of the scenarios driven across the two transitions did not behave as expected:\n  {}",
        failures.len(),
        failures.join("\n  ")
    );
}
