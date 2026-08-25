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

//! Proxied / network-outage connectivity tests (Toxiproxy).
//!
//! Ports the .NET `PgWrapperProxiedConnectionTest` /
//! `MySqlConnectorWrapperProxiedConnectionTest` shape: connect to a database
//! through a Toxiproxy endpoint, verify a query works, cut connectivity to that
//! instance, verify the next query fails, then restore connectivity. Covers both
//! engines (PG via `aws-sqlx-postgres`, MySQL via `aws-sqlx-mysql`); each test
//! self-gates to the engine the environment provisioned.
//!
//! ## Guards / gating
//! - Requires `TEST_ENV_INFO_JSON` (host-driven) — hard-fails otherwise (see
//!   `common::env_info`).
//! - Requires the `NETWORK_OUTAGES_ENABLED` feature (the host only provisions
//!   Toxiproxy when it is set) — soft-skip otherwise, mirroring the reference
//!   wrappers' `RequireTestEnvironmentFeatures`.
//! - Each test self-gates on engine (PG test skips a MySQL env and vice-versa).
//!
//! ## Driver choice: sqlx only
//! The proxied endpoint's hostname (`...proxied`) differs from the RDS
//! certificate's hostname, so a TLS config that verifies the server name would
//! reject it. sqlx's `sslmode=require` encrypts WITHOUT verifying the hostname,
//! which works through the proxy. The tokio-postgres path uses a verifying
//! rustls config, so it is not usable here — hence the PG proxied test uses the
//! sqlx PG driver, not the tokio one.
//!
//! ## Why the failing query is timeout-wrapped
//! Cutting connectivity uses `bandwidth rate=0` toxics, which STALL data rather
//! than reset the socket. A query issued while poisoned therefore hangs until a
//! client-side timeout — we wrap it in `tokio::time::timeout` and treat a
//! timeout OR a driver error as the expected "connectivity is down" signal.
//!
//! ## Cleanup safety
//! Connectivity is restored BEFORE the failure assertion, so a failed assertion
//! (panic) never leaves the proxy poisoned for later tests. `enable_connectivity`
//! is idempotent, so the restore is safe even if the disable partially ran.

mod common;

use std::time::Duration;

use aws_rust_integration_tests::{
    DatabaseEngine, GuardOutcome, Target, TestEnvironmentFeatures, TestEnvironmentInfo,
    instance_id_sql, require_feature, sqlx_mysql_url, sqlx_pg_url, toxiproxy::ProxyRegistry,
};
use aws_sqlx_mysql::AwsMySqlConnection;
use aws_sqlx_postgres::{App, AwsPgConnection};

/// How long to wait for the poisoned query before concluding connectivity is
/// down. Generous enough to avoid flakiness, short enough to keep the test fast.
const POISONED_QUERY_TIMEOUT: Duration = Duration::from_secs(10);

/// The query used to confirm liveness. Prefers the instance-id query (proves a
/// real node), falling back to `SELECT 1`.
fn liveness_sql(info: &TestEnvironmentInfo) -> &'static str {
    instance_id_sql(info.request.engine, info.request.deployment).unwrap_or("SELECT 1")
}

/// Engine-agnostic proxied-test setup: build the proxy registry, resolve the
/// first proxied instance as a connection target, and grab that instance's id.
/// Shared by both engine tests so the (identical) wiring lives in one place.
/// Returns `None` (with a logged reason) when the network-outage feature is off
/// or proxy info is missing — the caller treats that as a skip.
fn proxy_setup(info: &TestEnvironmentInfo) -> Option<(ProxyRegistry, Target, String)> {
    if let GuardOutcome::Skip(reason) =
        require_feature(info, TestEnvironmentFeatures::NetworkOutagesEnabled)
    {
        eprintln!("[skip] {reason}");
        return None;
    }

    let registry = ProxyRegistry::from_env_info(info).expect("build proxy registry");
    let target = Target::from_proxy_instance(info, 0).expect("resolve proxy instance target");
    let instance_id = info
        .proxy_database_info
        .as_ref()
        .and_then(|p| p.database_info.instances.first())
        .map(|i| i.instance_id.clone())
        .expect("proxied instance id");
    Some((registry, target, instance_id))
}

/// Assert a captured poisoned-query outcome represents "connectivity is down".
/// `Ok(Ok(()))` means the query succeeded despite the outage — a test failure.
fn assert_outage(outcome: Result<Result<(), sqlx::Error>, tokio::time::error::Elapsed>) {
    match outcome {
        Err(_elapsed) => { /* timed out while blocked — expected */ }
        Ok(Err(_db_err)) => { /* driver surfaced an error — expected */ }
        Ok(Ok(())) => panic!("query unexpectedly succeeded while connectivity was disabled"),
    }
}

#[tokio::test]
async fn pg_proxied_connection_outage() {
    let info = common::env_info();
    if info.request.engine != DatabaseEngine::Pg {
        eprintln!(
            "[skip] engine {:?} is not PG; skipping",
            info.request.engine
        );
        return;
    }
    let Some((registry, target, instance_id)) = proxy_setup(&info) else {
        return;
    };

    let url = sqlx_pg_url(&target);
    let sql = liveness_sql(&info);

    // Run the liveness query on a PG connection.
    async fn run(conn: &mut AwsPgConnection, sql: &str) -> Result<(), sqlx::Error> {
        sqlx::query(sql).fetch_one(conn).await.map(|_| ())
    }

    // Ensure a clean starting state (no leftover toxics from a prior run).
    registry.enable_all_connectivity().await;

    let app = App::new();
    let mut conn = AwsPgConnection::connect(&app, &url)
        .await
        .expect("connect through proxy");

    // 1. Baseline: the query works through the proxy.
    run(&mut conn, sql)
        .await
        .expect("baseline query through proxy should succeed");

    // 2. Cut connectivity to this instance.
    registry
        .disable_connectivity(&instance_id)
        .await
        .expect("disable connectivity");

    // 3. The query should now fail (hang -> timeout, or driver error). Capture
    //    the outcome but DO NOT assert yet — restore connectivity first so a
    //    failed assertion can't leave the proxy poisoned.
    let poisoned_outcome = tokio::time::timeout(POISONED_QUERY_TIMEOUT, run(&mut conn, sql)).await;

    // 4. Restore connectivity (idempotent) BEFORE asserting.
    registry
        .enable_connectivity(&instance_id)
        .await
        .expect("re-enable connectivity");

    // 5. Now assert the poisoned query did not succeed.
    assert_outage(poisoned_outcome);
}

#[tokio::test]
async fn mysql_proxied_connection_outage() {
    let info = common::env_info();
    if info.request.engine != DatabaseEngine::Mysql {
        eprintln!(
            "[skip] engine {:?} is not MySQL; skipping",
            info.request.engine
        );
        return;
    }
    let Some((registry, target, instance_id)) = proxy_setup(&info) else {
        return;
    };

    let url = sqlx_mysql_url(&target);
    let sql = liveness_sql(&info);

    // Run the liveness query on a MySQL connection. Distinct connection type from
    // the PG path (different sqlx `Database`), so the runner is engine-specific.
    async fn run(conn: &mut AwsMySqlConnection, sql: &str) -> Result<(), sqlx::Error> {
        sqlx::query(sql).fetch_one(conn).await.map(|_| ())
    }

    // Ensure a clean starting state (no leftover toxics from a prior run).
    registry.enable_all_connectivity().await;

    let app = App::new();
    let mut conn = AwsMySqlConnection::connect(&app, &url)
        .await
        .expect("connect through proxy");

    // 1. Baseline: the query works through the proxy.
    run(&mut conn, sql)
        .await
        .expect("baseline query through proxy should succeed");

    // 2. Cut connectivity to this instance.
    registry
        .disable_connectivity(&instance_id)
        .await
        .expect("disable connectivity");

    // 3. Poisoned query should fail (timeout or driver error); capture, don't assert yet.
    let poisoned_outcome = tokio::time::timeout(POISONED_QUERY_TIMEOUT, run(&mut conn, sql)).await;

    // 4. Restore connectivity (idempotent) BEFORE asserting.
    registry
        .enable_connectivity(&instance_id)
        .await
        .expect("re-enable connectivity");

    // 5. Assert the poisoned query did not succeed.
    assert_outage(poisoned_outcome);
}
