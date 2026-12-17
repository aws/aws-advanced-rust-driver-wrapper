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

//! Shared helpers for the integration test crates in `tests/`.
//!
//! Files in subdirectories of `tests/` are compiled as plain modules rather
//! than as their own test crates, so `common` adds no empty test binary.
//!
//! Each integration test file pulls this in with `mod common;` and calls
//! `common::env_info()` to load the host/container contract. If the env var is
//! absent or malformed the test **panics** (= test failure in libtest).

// Compiled into every test binary, each of which uses a different subset, so
// items unused by one binary would warn there.
#![allow(dead_code)]

/// The failover test bodies, instantiated once per failover plugin by the
/// suites that drive them.
pub mod failover_suite;

use std::sync::Once;
use std::time::Duration;

use aws_advanced_rust_wrapper_sqlx_mysql::{
    App as MysqlApp, AwsMySqlConnection, SqlxMySqlDriverDialect,
};
use aws_advanced_rust_wrapper_sqlx_postgres::{App as PgApp, AwsPgConnection, SqlxPgDriverDialect};
use aws_advanced_rust_wrapper_tokio_postgres::{
    App as TokioApp, AwsClient, AwsGenericClient, Error, TokioDriverDialect,
};
use aws_rust_integration_tests::aurora_util::{AuroraTestUtility, GlobalAuroraTestUtility};
use aws_rust_integration_tests::{
    FailoverKind, GdbFailoverMode, GdbRegion, Target, TestDriver, TestEnvironmentInfo,
    classify_sqlx_error, classify_wrapper_error, describe_error, proxied_tls_connector,
    rustls_config, unverified_hostname_tls_connector,
};
use tokio_postgres_rustls::MakeRustlsConnect;

static INIT_LOGGER: Once = Once::new();

/// Initialize logging once per test binary. Safe to call from every test.
pub fn init_logging() {
    INIT_LOGGER.call_once(|| {
        let mut builder = env_logger::Builder::from_default_env();
        // Info is only the default: RUST_LOG wins when set, so raising the level
        // for one run needs no code change.
        if std::env::var_os("RUST_LOG").is_none() {
            builder.filter_level(log::LevelFilter::Info);
        }
        // Ignore the error if a global logger is already installed.
        let _ = builder.is_test(true).try_init();
    });
}

/// Load the test environment info from `TEST_ENV_INFO_JSON`, initializing
/// logging and clearing the host availability cache as side effects.
///
/// Every test calls this first, so it is where per-test state is reset. The
/// availability cache is process-wide and keeps entries for five minutes;
/// without the reset a host that failover marked unavailable in an earlier test
/// stays hidden from host selection in this one.
///
/// **Panics** (→ test goes RED in libtest) if the variable is absent or
/// malformed. These tests only ever run under the Java host, so an absent or
/// broken contract is always a real failure, never a skip.
///
/// Driver/feature mismatch (test doesn't apply to this environment) is a
/// different concern and remains a *legitimate* skip via `require_driver` /
/// `require_feature` — those early-return without panicking.
pub fn env_info() -> TestEnvironmentInfo {
    init_logging();
    aws_advanced_rust_wrapper_core::reset_host_availability_cache();
    TestEnvironmentInfo::from_env().unwrap_or_else(|e| {
        panic!(
            "TEST_ENV_INFO_JSON is absent or failed to parse — \
             integration tests require the Java host to provision a database \
             and inject this variable. Error: {e}"
        )
    })
}

// ===== Cluster helpers =====

/// Outer guard for a failover query. Must exceed the `failover_timeout_ms` in
/// effect (300s by default) so the plugin's own outcome surfaces instead of a
/// guard timeout. Tests wanting a fast failure shorten `failover_timeout_ms`.
pub const FAILOVER_QUERY_TIMEOUT: Duration = Duration::from_secs(310);

/// How long to wait for every instance to be healthy before a test begins.
/// A test that crashes an instance can leave the next one starting mid-recovery.
pub const CLUSTER_READY_TIMEOUT: Duration = Duration::from_secs(180);

/// Ids of every instance in the provisioned cluster.
pub fn all_instance_ids(info: &TestEnvironmentInfo) -> Vec<String> {
    info.database_info
        .instances
        .iter()
        .map(|i| i.instance_id.clone())
        .collect()
}

/// Index of the instance with the given id in the (non-proxied) instance list.
pub fn instance_index(info: &TestEnvironmentInfo, instance_id: &str) -> usize {
    info.database_info
        .instances
        .iter()
        .position(|i| i.instance_id.eq_ignore_ascii_case(instance_id))
        .unwrap_or_else(|| panic!("instance '{instance_id}' not in database info"))
}

/// The proxied instance endpoint for `instance_id`. Connecting to a named
/// instance avoids the cluster endpoint's DNS indirection: its host changes even
/// when the same node is re-elected, which makes "did the host change?"
/// assertions meaningless.
pub fn proxied_instance_target(info: &TestEnvironmentInfo, instance_id: &str) -> Target {
    Target::from_proxy_instance(info, instance_index(info, instance_id))
        .expect("proxied instance target")
}

/// Block until the cluster and every instance report `available`, panicking if
/// they do not within [`CLUSTER_READY_TIMEOUT`]. Run before each test so it
/// starts from a healthy cluster rather than one an earlier test left recovering.
pub async fn wait_for_healthy_cluster(util: &AuroraTestUtility, info: &TestEnvironmentInfo) {
    util.wait_until_cluster_available().await;
    if let Err(e) = util
        .make_sure_instances_up(&all_instance_ids(info), CLUSTER_READY_TIMEOUT)
        .await
    {
        panic!("cluster was not healthy before the test started: {e}");
    }
}

// ===== Driver-agnostic connection wrapper =====

/// TLS connector for the **proxied** tokio path. A Toxiproxy endpoint answers
/// to `<real-host>.proxied`, a name no certificate carries, so this verifies
/// against the un-suffixed host rather than waiving verification.
pub type ProxiedTls = aws_rust_integration_tests::ProxiedTlsConnector;

/// TLS connector for the **real-endpoint** tokio path, verifying against the
/// RDS CA bundle. Real endpoints' certificates match their hostnames.
pub type VerifyingTls = MakeRustlsConnect;

/// Error from a test operation. tokio-postgres returns the wrapper's typed
/// `Error` while the sqlx boundary flattens it into `sqlx::Error`, so
/// both are kept and handed to their respective classifier.
pub enum TestError {
    Sqlx(sqlx::Error),
    Plugin(Error),
}

impl std::fmt::Display for TestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TestError::Sqlx(e) => write!(f, "{e}"),
            TestError::Plugin(e) => write!(f, "{e}"),
        }
    }
}

/// Renders via `Display` so `.expect()` panics carry the driver message.
impl std::fmt::Debug for TestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

impl TestError {
    /// Render with the whole cause chain. The drivers' top-level `Display` is
    /// opaque: tokio-postgres renders a server error as just "db error" and
    /// keeps the server's own message in its source, so anything matching on
    /// the server text has to walk the chain to find it.
    pub fn describe(&self) -> String {
        match self {
            TestError::Sqlx(e) => describe_error(e),
            TestError::Plugin(e) => describe_error(e),
        }
    }
}

/// Classify a failover outcome regardless of which driver produced the error.
pub fn classify(err: &TestError) -> FailoverKind {
    match err {
        TestError::Sqlx(e) => classify_sqlx_error(e),
        TestError::Plugin(e) => classify_wrapper_error(e),
    }
}

/// Shared wrapper services, one per driver, kept alive alongside the connection.
/// Generic over the tokio TLS connector because the proxied and real-endpoint
/// suites verify differently (see [`ProxiedTls`] and [`VerifyingTls`]). The
/// `where` clauses repeat because `AwsClient` carries them on the struct itself.
pub enum TestApp<T>
where
    T: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send + 'static,
    T::TlsConnect: Send,
    <T::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    SqlxPg(PgApp<SqlxPgDriverDialect>),
    SqlxMysql(MysqlApp<SqlxMySqlDriverDialect>),
    TokioPg(TokioApp<TokioDriverDialect<T>>, T),
}

/// An open test connection.
pub enum TestConn<T>
where
    T: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send + 'static,
    T::TlsConnect: Send,
    <T::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    SqlxPg(AwsPgConnection),
    SqlxMysql(AwsMySqlConnection),
    TokioPg(AwsClient<T>),
}

impl TestApp<ProxiedTls> {
    /// Build an app for the proxied path, verifying the certificate against the
    /// host behind the `.proxied` alias.
    pub fn proxied(driver: TestDriver) -> Self {
        Self::with_tls(driver, || {
            proxied_tls_connector().expect("build proxied TLS connector")
        })
    }

    /// [`Self::proxied`], without hostname verification. Only for the
    /// RDS-Proxy-shaped alias, which names a proxy no certificate can carry.
    pub fn proxied_unverified_hostname(driver: TestDriver) -> Self {
        Self::with_tls(driver, || {
            unverified_hostname_tls_connector().expect("build unverified-hostname TLS connector")
        })
    }
}

impl TestApp<VerifyingTls> {
    /// Build an app for the real-endpoint path, verifying against the RDS CA.
    pub fn verifying(driver: TestDriver) -> Self {
        Self::with_tls(driver, || {
            MakeRustlsConnect::new(rustls_config().expect("build rustls config"))
        })
    }
}

impl<T> TestApp<T>
where
    T: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send + 'static,
    T::TlsConnect: Send,
    <T::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    /// Build an app, constructing the TLS connector lazily so the sqlx variants
    /// never pay for — or fail on — a connector they do not use.
    fn with_tls(driver: TestDriver, tls: impl FnOnce() -> T) -> Self {
        match driver {
            TestDriver::SqlxPostgres => TestApp::SqlxPg(PgApp::new()),
            TestDriver::SqlxMysql => TestApp::SqlxMysql(MysqlApp::new()),
            TestDriver::TokioPostgres => TestApp::TokioPg(TokioApp::new(), tls()),
        }
    }
}

impl<T> TestApp<T>
where
    T: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send + 'static,
    T::TlsConnect: Send,
    <T::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    /// Open a connection through the wrapper with the given connection string.
    pub async fn connect(&self, conn_str: &str) -> Result<TestConn<T>, TestError> {
        match self {
            TestApp::SqlxPg(app) => AwsPgConnection::connect(app, conn_str)
                .await
                .map(TestConn::SqlxPg)
                .map_err(TestError::Sqlx),
            TestApp::SqlxMysql(app) => AwsMySqlConnection::connect(app, conn_str)
                .await
                .map(TestConn::SqlxMysql)
                .map_err(TestError::Sqlx),
            TestApp::TokioPg(app, tls) => {
                aws_advanced_rust_wrapper_tokio_postgres::connect(app, conn_str, tls.clone())
                    .await
                    .map(TestConn::TokioPg)
                    .map_err(TestError::Plugin)
            }
        }
    }
}

impl<T> TestConn<T>
where
    T: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send + 'static,
    T::TlsConnect: Send,
    <T::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    /// Execute a statement, discarding any rows. Used for both liveness probes
    /// and transaction-control statements.
    pub async fn execute(&mut self, sql: &str) -> Result<(), TestError> {
        match self {
            TestConn::SqlxPg(c) => sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(c)
                .await
                .map(|_| ())
                .map_err(TestError::Sqlx),
            // MySQL rejects BEGIN over the prepared-statement protocol (1295);
            // `raw_sql` uses text and still routes through the wrapper.
            TestConn::SqlxMysql(c) => sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
                .execute(c)
                .await
                .map(|_| ())
                .map_err(TestError::Sqlx),
            TestConn::TokioPg(c) => c
                .execute(sql, &[])
                .await
                .map(|_| ())
                .map_err(TestError::Plugin),
        }
    }

    /// Fetch a single string column (used for the instance-id query).
    pub async fn fetch_instance_id(&mut self, sql: &str) -> Result<String, TestError> {
        use sqlx::Row;
        match self {
            TestConn::SqlxPg(c) => sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_one(c)
                .await
                .and_then(|r| r.try_get::<String, _>(0))
                .map_err(TestError::Sqlx),
            TestConn::SqlxMysql(c) => sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_one(c)
                .await
                .and_then(|r| r.try_get::<String, _>(0))
                .map_err(TestError::Sqlx),
            TestConn::TokioPg(c) => c
                .query_one(sql, &[])
                .await
                .map(|r| r.get::<_, String>(0))
                .map_err(TestError::Plugin),
        }
    }

    /// Fetch a single integer column (used for the rollback row-count check).
    pub async fn fetch_i64(&mut self, sql: &str) -> Result<i64, TestError> {
        use sqlx::Row;
        match self {
            TestConn::SqlxPg(c) => sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_one(c)
                .await
                .and_then(|r| r.try_get::<i64, _>(0))
                .map_err(TestError::Sqlx),
            TestConn::SqlxMysql(c) => sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_one(c)
                .await
                .and_then(|r| r.try_get::<i64, _>(0))
                .map_err(TestError::Sqlx),
            TestConn::TokioPg(c) => c
                .query_one(sql, &[])
                .await
                .map(|r| r.get::<_, i64>(0))
                .map_err(TestError::Plugin),
        }
    }

    /// Runs a transaction through the driver's guard API: begin, insert, then
    /// `interrupt` (for example a writer crash), then a second insert bounded by
    /// `timeout` and a commit on the same guard. Returns the second insert's
    /// outcome and the commit's result.
    pub async fn guard_transaction_across(
        &mut self,
        table: &str,
        timeout: Duration,
        interrupt: impl std::future::Future<Output = ()>,
    ) -> (
        Result<Result<(), TestError>, tokio::time::error::Elapsed>,
        Result<(), TestError>,
    ) {
        let first = format!("INSERT INTO {table} VALUES (1)");
        let second = format!("INSERT INTO {table} VALUES (2)");
        match self {
            TestConn::SqlxPg(c) => {
                let mut tx = c.begin().await.expect("begin");
                sqlx::query(sqlx::AssertSqlSafe(first.as_str()))
                    .execute(&mut tx)
                    .await
                    .expect("insert in transaction");
                interrupt.await;
                let statement = tokio::time::timeout(
                    timeout,
                    sqlx::query(sqlx::AssertSqlSafe(second.as_str())).execute(&mut tx),
                )
                .await
                .map(|r| r.map(|_| ()).map_err(TestError::Sqlx));
                (statement, tx.commit().await.map_err(TestError::Sqlx))
            }
            TestConn::SqlxMysql(c) => {
                let mut tx = c.begin().await.expect("begin");
                sqlx::query(sqlx::AssertSqlSafe(first.as_str()))
                    .execute(&mut tx)
                    .await
                    .expect("insert in transaction");
                interrupt.await;
                let statement = tokio::time::timeout(
                    timeout,
                    sqlx::query(sqlx::AssertSqlSafe(second.as_str())).execute(&mut tx),
                )
                .await
                .map(|r| r.map(|_| ()).map_err(TestError::Sqlx));
                (statement, tx.commit().await.map_err(TestError::Sqlx))
            }
            TestConn::TokioPg(c) => {
                let mut tx = c.transaction().await.expect("begin");
                tx.execute(first.as_str(), &[])
                    .await
                    .expect("insert in transaction");
                interrupt.await;
                let statement = tokio::time::timeout(timeout, tx.execute(second.as_str(), &[]))
                    .await
                    .map(|r| r.map(|_| ()).map_err(TestError::Plugin));
                (statement, tx.commit().await.map_err(TestError::Plugin))
            }
        }
    }

    /// Runs a transaction through the driver's guard API: begin, insert, then
    /// `interrupt` (for example a writer crash), then a second insert bounded by
    /// `timeout`, and then drops the guard without commit or rollback. Returns
    /// the second insert's outcome.
    pub async fn guard_dropped_across(
        &mut self,
        table: &str,
        timeout: Duration,
        interrupt: impl std::future::Future<Output = ()>,
    ) -> Result<Result<(), TestError>, tokio::time::error::Elapsed> {
        let first = format!("INSERT INTO {table} VALUES (1)");
        let second = format!("INSERT INTO {table} VALUES (2)");
        match self {
            TestConn::SqlxPg(c) => {
                let mut tx = c.begin().await.expect("begin");
                sqlx::query(sqlx::AssertSqlSafe(first.as_str()))
                    .execute(&mut tx)
                    .await
                    .expect("insert in transaction");
                interrupt.await;
                tokio::time::timeout(
                    timeout,
                    sqlx::query(sqlx::AssertSqlSafe(second.as_str())).execute(&mut tx),
                )
                .await
                .map(|r| r.map(|_| ()).map_err(TestError::Sqlx))
            }
            TestConn::SqlxMysql(c) => {
                let mut tx = c.begin().await.expect("begin");
                sqlx::query(sqlx::AssertSqlSafe(first.as_str()))
                    .execute(&mut tx)
                    .await
                    .expect("insert in transaction");
                interrupt.await;
                tokio::time::timeout(
                    timeout,
                    sqlx::query(sqlx::AssertSqlSafe(second.as_str())).execute(&mut tx),
                )
                .await
                .map(|r| r.map(|_| ()).map_err(TestError::Sqlx))
            }
            TestConn::TokioPg(c) => {
                let mut tx = c.transaction().await.expect("begin");
                tx.execute(first.as_str(), &[])
                    .await
                    .expect("insert in transaction");
                interrupt.await;
                tokio::time::timeout(timeout, tx.execute(second.as_str(), &[]))
                    .await
                    .map(|r| r.map(|_| ()).map_err(TestError::Plugin))
            }
        }
    }
}

impl<T> TestConn<T>
where
    T: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send + 'static,
    T::TlsConnect: Send,
    <T::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    /// Whether a transaction may be open on this connection, including one whose
    /// outcome is unknown after a failover.
    pub fn in_transaction(&self) -> bool {
        match self {
            TestConn::SqlxPg(c) => c.in_transaction(),
            TestConn::SqlxMysql(c) => c.in_transaction(),
            TestConn::TokioPg(c) => c.in_transaction(),
        }
    }

    /// The host the wrapper currently considers this connection attached to.
    pub fn current_host(&self) -> Option<String> {
        let spec = match self {
            TestConn::SqlxPg(c) => c.container().plugin_service().current_host(),
            TestConn::SqlxMysql(c) => c.container().plugin_service().current_host(),
            TestConn::TokioPg(c) => c.container().plugin_service().current_host(),
        };
        spec.map(|h| h.host)
    }
}

// ===== Driving a connection to a failover outcome =====

/// Gap between probes while waiting for a connection to notice an outage.
const DRIVE_POLL: Duration = Duration::from_secs(1);

/// What a connection ended up reporting.
#[derive(Debug)]
pub enum TerminalOutcome {
    /// Failover reported success. `landed` is the instance the connection
    /// settled on, or `None` if it never stopped reporting failover.
    Succeeded { landed: Option<String> },
    /// Failover reported that a transaction's outcome is unknown, so it must be
    /// retried from the beginning.
    TransactionUnknown { landed: Option<String> },
    /// Failover reported failure; the connection is dead. Carries the rendered
    /// error so a scenario can assert *why* it failed, not merely that it did.
    Failed { message: String },
    /// Not a failover signal at all — the connection died, or something
    /// unrelated went wrong. Carried rather than swallowed: it is a real finding.
    Other(String),
    /// The budget elapsed with the connection still answering normally.
    TimedOut,
}

/// Use `conn` until it reports a terminal failover outcome, or the budget runs
/// out. Polls rather than querying once, because an outage is applied
/// asynchronously: a rebooting instance keeps answering for seconds, so a
/// single query would succeed against a host that has not noticed yet.
pub async fn drive_until_terminal<T>(
    conn: &mut TestConn<T>,
    sql: &str,
    timeout: Duration,
) -> TerminalOutcome
where
    T: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send + 'static,
    T::TlsConnect: Send,
    <T::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match conn.fetch_instance_id(sql).await {
            Ok(_) => {
                if tokio::time::Instant::now() >= deadline {
                    return TerminalOutcome::TimedOut;
                }
                tokio::time::sleep(DRIVE_POLL).await;
            }
            Err(e) => {
                return match classify(&e) {
                    FailoverKind::Success => TerminalOutcome::Succeeded {
                        landed: settled_instance_id(conn, sql, deadline).await,
                    },
                    FailoverKind::TransactionStateUnknown => TerminalOutcome::TransactionUnknown {
                        landed: settled_instance_id(conn, sql, deadline).await,
                    },
                    FailoverKind::Failed => TerminalOutcome::Failed {
                        message: e.to_string(),
                    },
                    FailoverKind::NotFailover => TerminalOutcome::Other(e.to_string()),
                };
            }
        }
    }
}

/// Read where a connection settled after it signalled failover. Retries past
/// further failover signals, because the plugin can report success again on the
/// next call while it is still reattaching.
async fn settled_instance_id<T>(
    conn: &mut TestConn<T>,
    sql: &str,
    deadline: tokio::time::Instant,
) -> Option<String>
where
    T: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send + 'static,
    T::TlsConnect: Send,
    <T::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    loop {
        match conn.fetch_instance_id(sql).await {
            Ok(id) => return Some(id),
            Err(e) if classify(&e) == FailoverKind::Success => {
                if tokio::time::Instant::now() >= deadline {
                    return None;
                }
                tokio::time::sleep(DRIVE_POLL).await;
            }
            Err(_) => return None,
        }
    }
}

/// Whether a connection landed somewhere its mode permits. Resolves region and
/// role from live cluster membership, polling, because roles drift after every
/// failover and the RDS API can report pre-election roles for a while. Returns
/// `Err` so a caller can collect every verdict and still restore the environment.
pub async fn check_landing(
    util: &GlobalAuroraTestUtility,
    mode: GdbFailoverMode,
    home: GdbRegion,
    writer_region: GdbRegion,
    landed: &str,
) -> Result<(), String> {
    let allowed = mode.allowed(home, writer_region);
    let (region, role) = util
        .locate_instance_settled(landed, &allowed)
        .await
        .map_err(|e| format!("could not locate '{landed}': {e}"))?;

    if allowed.contains(&(region, role)) {
        return Ok(());
    }
    Err(format!(
        "{} landed on '{landed}' ({region:?}, {role:?}) with home={home:?} and the writer in \
         {writer_region:?}; that mode permits only {allowed:?}",
        mode.as_str()
    ))
}

/// Assert a connection landed somewhere its mode permits.
pub async fn assert_landing_allowed(
    util: &GlobalAuroraTestUtility,
    mode: GdbFailoverMode,
    home: GdbRegion,
    writer_region: GdbRegion,
    landed: &str,
) {
    if let Err(message) = check_landing(util, mode, home, writer_region, landed).await {
        panic!("{message}");
    }
}

/// The instance ids one region of a global database published, in the order the
/// host listed them. Ordered so a test needing two distinct hosts in one region
/// knows which it took away. These are hosts, not roles — roles drift with every
/// failover and are resolved live.
pub fn region_instance_ids(info: &TestEnvironmentInfo, region: GdbRegion) -> Vec<String> {
    let db = match region {
        GdbRegion::Primary => &info.database_info,
        GdbRegion::Secondary => info
            .secondary_database_info
            .as_ref()
            .expect("secondaryDatabaseInfo for a global environment"),
    };
    db.instances.iter().map(|i| i.instance_id.clone()).collect()
}
