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

//! Unit tests for DatabaseDialect enum — pure methods and async methods
//! using a MockQueryExecutor.

use std::collections::HashSet;
use std::collections::VecDeque;

use async_trait::async_trait;

use crate::database_dialect::DatabaseDialect;
use crate::database_dialect::pg_dialect::PgDialect;
use crate::database_dialect::aurora_pg_dialect::AuroraPgDialect;
use crate::database_dialect::rds_pg_dialect::RdsPgDialect;
use crate::database_dialect::mysql_dialect::MysqlDialect;
use crate::database_dialect::aurora_mysql_dialect::AuroraMysqlDialect;
use crate::database_dialect::rds_mysql_dialect::RdsMysqlDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::host_info::{HostRole, HostSpec};
use crate::plugins::PluginError;
use crate::properties::Properties;

// ─── MockQueryExecutor ───────────────────────────────────────────────────────

/// A configurable mock executor for testing dialect async methods.
///
/// Each method pops the next result from its respective queue.
/// If the queue is empty, it returns a default "no more mock results" error.
#[derive(Debug, Default)]
struct MockQueryExecutor {
    check_exists_results: VecDeque<Result<bool, PluginError>>,
    query_bool_results: VecDeque<Result<Option<bool>, PluginError>>,
    query_int_results: VecDeque<Result<Option<i64>, PluginError>>,
    query_string_results: VecDeque<Result<Option<String>, PluginError>>,
    query_string_pair_results: VecDeque<Result<Option<(String, String)>, PluginError>>,
    query_topology_results: VecDeque<Result<Vec<HostSpec>, PluginError>>,
    /// Track which SQL queries were executed, in order.
    executed_queries: Vec<String>,
}

impl MockQueryExecutor {
    fn new() -> Self {
        Self::default()
    }

    fn push_check_exists(&mut self, result: Result<bool, PluginError>) -> &mut Self {
        self.check_exists_results.push_back(result);
        self
    }

    fn push_query_bool(&mut self, result: Result<Option<bool>, PluginError>) -> &mut Self {
        self.query_bool_results.push_back(result);
        self
    }

    fn push_query_string(&mut self, result: Result<Option<String>, PluginError>) -> &mut Self {
        self.query_string_results.push_back(result);
        self
    }

    fn push_query_string_pair(
        &mut self,
        result: Result<Option<(String, String)>, PluginError>,
    ) -> &mut Self {
        self.query_string_pair_results.push_back(result);
        self
    }
}

#[async_trait]
impl QueryExecutor for MockQueryExecutor {
    async fn check_exists(&mut self, sql: &str) -> Result<bool, PluginError> {
        self.executed_queries.push(sql.to_string());
        self.check_exists_results
            .pop_front()
            .unwrap_or_else(|| Err("MockQueryExecutor: no more check_exists results".into()))
    }

    async fn query_bool(&mut self, sql: &str) -> Result<Option<bool>, PluginError> {
        self.executed_queries.push(sql.to_string());
        self.query_bool_results
            .pop_front()
            .unwrap_or_else(|| Err("MockQueryExecutor: no more query_bool results".into()))
    }

    async fn query_int(&mut self, sql: &str) -> Result<Option<i64>, PluginError> {
        self.executed_queries.push(sql.to_string());
        self.query_int_results
            .pop_front()
            .unwrap_or_else(|| Err("MockQueryExecutor: no more query_int results".into()))
    }

    async fn query_string(&mut self, sql: &str) -> Result<Option<String>, PluginError> {
        self.executed_queries.push(sql.to_string());
        self.query_string_results
            .pop_front()
            .unwrap_or_else(|| Err("MockQueryExecutor: no more query_string results".into()))
    }

    async fn query_string_pair(
        &mut self,
        sql: &str,
    ) -> Result<Option<(String, String)>, PluginError> {
        self.executed_queries.push(sql.to_string());
        self.query_string_pair_results
            .pop_front()
            .unwrap_or_else(|| Err("MockQueryExecutor: no more query_string_pair results".into()))
    }

    async fn query_topology(
        &mut self,
        sql: &str,
        _instance_host_pattern: &str,
        _default_port: u16,
    ) -> Result<Vec<HostSpec>, PluginError> {
        self.executed_queries.push(sql.to_string());
        self.query_topology_results
            .pop_front()
            .unwrap_or_else(|| Err("MockQueryExecutor: no more query_topology results".into()))
    }
}

// ─── Helper ──────────────────────────────────────────────────────────────────

/// All dialect variants for iteration.
fn all_dialects() -> Vec<(&'static str, DatabaseDialect)> {
    vec![
        ("Pg", DatabaseDialect::Pg(PgDialect)),
        ("AuroraPg", DatabaseDialect::AuroraPg(AuroraPgDialect)),
        ("RdsPg", DatabaseDialect::RdsPg(RdsPgDialect)),
        ("Mysql", DatabaseDialect::Mysql(MysqlDialect)),
        ("AuroraMysql", DatabaseDialect::AuroraMysql(AuroraMysqlDialect)),
        ("RdsMysql", DatabaseDialect::RdsMysql(RdsMysqlDialect)),
    ]
}

// ─── Pure method tests ───────────────────────────────────────────────────────

#[test]
fn test_default_port_is_nonzero_for_all_dialects() {
    for (name, dialect) in all_dialects() {
        let port = dialect.default_port();
        assert!(port > 0, "{name} returned port 0");
    }
}

#[test]
fn test_pg_dialects_use_port_5432() {
    let pg_dialects: [DatabaseDialect; 3] = [DatabaseDialect::Pg(PgDialect), DatabaseDialect::AuroraPg(AuroraPgDialect), DatabaseDialect::RdsPg(RdsPgDialect)];
    for dialect in pg_dialects {
        assert_eq!(dialect.default_port(), 5432);
    }
}

#[test]
fn test_mysql_dialects_use_port_3306() {
    let mysql_dialects: [DatabaseDialect; 3] = [DatabaseDialect::Mysql(MysqlDialect), DatabaseDialect::AuroraMysql(AuroraMysqlDialect), DatabaseDialect::RdsMysql(RdsMysqlDialect)];
    for dialect in mysql_dialects {
        assert_eq!(dialect.default_port(), 3306);
    }
}

#[test]
fn test_dialect_update_candidates_are_unique() {
    for (name, dialect) in all_dialects() {
        let candidates = dialect.dialect_update_candidates();
        let unique: HashSet<&DatabaseDialect> = candidates.iter().collect();
        assert_eq!(
            unique.len(),
            candidates.len(),
            "{name} has duplicate dialect update candidates"
        );
    }
}

#[test]
fn test_aurora_mysql_has_no_update_candidates() {
    assert!(
        DatabaseDialect::AuroraMysql(AuroraMysqlDialect).dialect_update_candidates().is_empty(),
        "AuroraMysql should have no upgrade candidates (it's the top of the chain)"
    );
}

#[test]
fn test_host_alias_query_is_nonempty_for_all_dialects() {
    for (name, dialect) in all_dialects() {
        let query = dialect.host_alias_query();
        assert!(!query.is_empty(), "{name} returned empty host alias query");
    }
}

#[test]
fn test_server_version_query_is_nonempty_for_all_dialects() {
    for (name, dialect) in all_dialects() {
        let query = dialect.server_version_query();
        assert!(!query.is_empty(), "{name} returned empty server version query");
    }
}

#[test]
fn test_topology_query_only_for_aurora_dialects() {
    assert!(DatabaseDialect::AuroraPg(AuroraPgDialect).topology_query().is_some());
    assert!(DatabaseDialect::AuroraMysql(AuroraMysqlDialect).topology_query().is_some());
    assert!(DatabaseDialect::Pg(PgDialect).topology_query().is_none());
    assert!(DatabaseDialect::Mysql(MysqlDialect).topology_query().is_none());
    assert!(DatabaseDialect::RdsPg(RdsPgDialect).topology_query().is_none());
    assert!(DatabaseDialect::RdsMysql(RdsMysqlDialect).topology_query().is_none());
}

#[test]
fn test_writer_id_query_only_for_aurora_dialects() {
    assert!(DatabaseDialect::AuroraPg(AuroraPgDialect).writer_id_query().is_some());
    assert!(DatabaseDialect::AuroraMysql(AuroraMysqlDialect).writer_id_query().is_some());
    assert!(DatabaseDialect::Pg(PgDialect).writer_id_query().is_none());
    assert!(DatabaseDialect::Mysql(MysqlDialect).writer_id_query().is_none());
    assert!(DatabaseDialect::RdsPg(RdsPgDialect).writer_id_query().is_none());
    assert!(DatabaseDialect::RdsMysql(RdsMysqlDialect).writer_id_query().is_none());
}

#[test]
fn test_supports_topology() {
    assert!(DatabaseDialect::AuroraPg(AuroraPgDialect).supports_topology());
    assert!(DatabaseDialect::AuroraMysql(AuroraMysqlDialect).supports_topology());
    assert!(!DatabaseDialect::Pg(PgDialect).supports_topology());
    assert!(!DatabaseDialect::Mysql(MysqlDialect).supports_topology());
    assert!(!DatabaseDialect::RdsPg(RdsPgDialect).supports_topology());
    assert!(!DatabaseDialect::RdsMysql(RdsMysqlDialect).supports_topology());
}

#[test]
fn test_database_dialect_is_copy() {
    let d = DatabaseDialect::AuroraPg(AuroraPgDialect);
    let d2 = d; // Copy
    assert_eq!(d, d2);
}

// ─── Async method tests using MockQueryExecutor ──────────────────────────────

#[tokio::test]
async fn test_host_role_maps_true_to_reader_for_pg_dialects() {
    let pg_dialects: [DatabaseDialect; 3] = [DatabaseDialect::Pg(PgDialect), DatabaseDialect::AuroraPg(AuroraPgDialect), DatabaseDialect::RdsPg(RdsPgDialect)];
    for dialect in pg_dialects {
        let mut mock = MockQueryExecutor::new();
        mock.push_query_bool(Ok(Some(true)));
        let role = dialect.host_role(&mut mock).await.unwrap();
        assert_eq!(role, HostRole::Reader);
    }
}

#[tokio::test]
async fn test_host_role_maps_false_to_writer_for_pg_dialects() {
    let pg_dialects: [DatabaseDialect; 3] = [DatabaseDialect::Pg(PgDialect), DatabaseDialect::AuroraPg(AuroraPgDialect), DatabaseDialect::RdsPg(RdsPgDialect)];
    for dialect in pg_dialects {
        let mut mock = MockQueryExecutor::new();
        mock.push_query_bool(Ok(Some(false)));
        let role = dialect.host_role(&mut mock).await.unwrap();
        assert_eq!(role, HostRole::Writer);
    }
}

#[tokio::test]
async fn test_host_role_maps_true_to_reader_for_mysql_dialects() {
    let mysql_dialects: [DatabaseDialect; 3] = [DatabaseDialect::Mysql(MysqlDialect), DatabaseDialect::AuroraMysql(AuroraMysqlDialect), DatabaseDialect::RdsMysql(RdsMysqlDialect)];
    for dialect in mysql_dialects {
        let mut mock = MockQueryExecutor::new();
        mock.push_query_bool(Ok(Some(true)));
        let role = dialect.host_role(&mut mock).await.unwrap();
        assert_eq!(role, HostRole::Reader);
    }
}

#[tokio::test]
async fn test_host_role_maps_false_to_writer_for_mysql_dialects() {
    let mysql_dialects: [DatabaseDialect; 3] = [DatabaseDialect::Mysql(MysqlDialect), DatabaseDialect::AuroraMysql(AuroraMysqlDialect), DatabaseDialect::RdsMysql(RdsMysqlDialect)];
    for dialect in mysql_dialects {
        let mut mock = MockQueryExecutor::new();
        mock.push_query_bool(Ok(Some(false)));
        let role = dialect.host_role(&mut mock).await.unwrap();
        assert_eq!(role, HostRole::Writer);
    }
}

#[tokio::test]
async fn test_host_role_returns_error_on_none() {
    for (name, dialect) in all_dialects() {
        let mut mock = MockQueryExecutor::new();
        mock.push_query_bool(Ok(None));
        let result = dialect.host_role(&mut mock).await;
        assert!(result.is_err(), "{name} should error when query returns None");
    }
}

#[tokio::test]
async fn test_host_id_preserves_returned_string_pair() {
    for (name, dialect) in all_dialects() {
        let mut mock = MockQueryExecutor::new();
        let expected = ("instance-1".to_string(), "instance-1.cluster.rds.amazonaws.com".to_string());
        mock.push_query_string_pair(Ok(Some(expected.clone())));
        let result = dialect.host_id(&mut mock).await.unwrap();
        assert_eq!(
            result,
            Some(expected),
            "{name} did not preserve the string pair from executor"
        );
    }
}

#[tokio::test]
async fn test_host_id_returns_none_when_executor_returns_none() {
    for (name, dialect) in all_dialects() {
        let mut mock = MockQueryExecutor::new();
        mock.push_query_string_pair(Ok(None));
        let result = dialect.host_id(&mut mock).await.unwrap();
        assert_eq!(result, None, "{name} should return None when executor returns None");
    }
}

#[tokio::test]
async fn test_aurora_pg_is_dialect_short_circuits_on_first_failure() {
    let dialect = DatabaseDialect::AuroraPg(AuroraPgDialect);
    let mut mock = MockQueryExecutor::new();
    // Step 1 fails: pg_proc doesn't exist
    mock.push_check_exists(Ok(false));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(!result);
    assert_eq!(mock.executed_queries.len(), 1);
}

#[tokio::test]
async fn test_aurora_pg_is_dialect_short_circuits_on_second_failure() {
    let dialect = DatabaseDialect::AuroraPg(AuroraPgDialect);
    let mut mock = MockQueryExecutor::new();
    // Step 1 passes
    mock.push_check_exists(Ok(true));
    // Step 2 fails: aurora_stat_utils not found
    mock.push_query_bool(Ok(Some(false)));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(!result);
    assert_eq!(mock.executed_queries.len(), 2);
}

#[tokio::test]
async fn test_aurora_pg_is_dialect_succeeds_when_all_checks_pass() {
    let dialect = DatabaseDialect::AuroraPg(AuroraPgDialect);
    let mut mock = MockQueryExecutor::new();
    // Step 1: pg_proc exists
    mock.push_check_exists(Ok(true));
    // Step 2: aurora_stat_utils = true
    mock.push_query_bool(Ok(Some(true)));
    // Step 3: topology function exists
    mock.push_check_exists(Ok(true));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(result);
    assert_eq!(mock.executed_queries.len(), 3);
}

#[tokio::test]
async fn test_rds_pg_is_dialect_short_circuits_on_first_failure() {
    let dialect = DatabaseDialect::RdsPg(RdsPgDialect);
    let mut mock = MockQueryExecutor::new();
    mock.push_check_exists(Ok(false));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(!result);
    assert_eq!(mock.executed_queries.len(), 1);
}

#[tokio::test]
async fn test_rds_pg_is_dialect_succeeds_when_all_checks_pass() {
    let dialect = DatabaseDialect::RdsPg(RdsPgDialect);
    let mut mock = MockQueryExecutor::new();
    mock.push_check_exists(Ok(true));
    mock.push_check_exists(Ok(true));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(result);
    assert_eq!(mock.executed_queries.len(), 2);
}

#[tokio::test]
async fn test_rds_mysql_is_dialect_short_circuits_on_wrong_version() {
    let dialect = DatabaseDialect::RdsMysql(RdsMysqlDialect);
    let mut mock = MockQueryExecutor::new();
    mock.push_query_string(Ok(Some("MySQL Community Server".to_string())));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(!result);
    assert_eq!(mock.executed_queries.len(), 1);
}

#[tokio::test]
async fn test_rds_mysql_is_dialect_succeeds_when_all_checks_pass() {
    let dialect = DatabaseDialect::RdsMysql(RdsMysqlDialect);
    let mut mock = MockQueryExecutor::new();
    mock.push_query_string(Ok(Some("Source distribution".to_string())));
    mock.push_query_string(Ok(Some(String::new())));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(result);
    assert_eq!(mock.executed_queries.len(), 2);
}

#[tokio::test]
async fn test_mysql_is_dialect_returns_true_for_mysql_version() {
    let dialect = DatabaseDialect::Mysql(MysqlDialect);
    let mut mock = MockQueryExecutor::new();
    mock.push_query_string(Ok(Some("MySQL Community Server - GPL".to_string())));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(result);
}

#[tokio::test]
async fn test_mysql_is_dialect_returns_false_for_non_mysql_version() {
    let dialect = DatabaseDialect::Mysql(MysqlDialect);
    let mut mock = MockQueryExecutor::new();
    mock.push_query_string(Ok(Some("MariaDB Server".to_string())));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(!result);
}

#[tokio::test]
async fn test_aurora_mysql_is_dialect_delegates_to_check_exists() {
    let dialect = DatabaseDialect::AuroraMysql(AuroraMysqlDialect);
    let mut mock = MockQueryExecutor::new();
    mock.push_check_exists(Ok(true));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(result);
    assert_eq!(mock.executed_queries.len(), 1);
}

#[tokio::test]
async fn test_prepare_connect_properties_is_noop_for_all_dialects() {
    for (name, dialect) in all_dialects() {
        let mut props = Properties::new();
        props.set("host", "localhost");
        props.set("port", "5432");
        let host_spec = HostSpec::new(
            "test-id".to_string(),
            "test-host".to_string(),
            5432,
            HostRole::Writer,
            0,
        );

        let len_before = props.len();
        dialect.prepare_connect_properties(&mut props, &host_spec);
        assert_eq!(
            props.len(),
            len_before,
            "{name} modified properties in prepare_connect_properties (should be no-op)"
        );
        assert_eq!(props.get("host"), Some("localhost"), "{name} changed 'host' property");
        assert_eq!(props.get("port"), Some("5432"), "{name} changed 'port' property");
    }
}


// ─── try_upgrade tests ───────────────────────────────────────────────────────

#[tokio::test]
async fn test_try_upgrade_from_pg_to_aurora_pg() {
    let dialect = DatabaseDialect::Pg(PgDialect);
    let mut mock = MockQueryExecutor::new();
    // PgDialect candidates: [AuroraPg, RdsPg]
    // AuroraPg.is_dialect: pg_proc exists, aurora_stat_utils = true, topology exists
    mock.push_check_exists(Ok(true));   // AuroraPg step 1: pg_proc
    mock.push_query_bool(Ok(Some(true))); // AuroraPg step 2: aurora_stat_utils
    mock.push_check_exists(Ok(true));   // AuroraPg step 3: topology

    // AuroraPg candidates: [RdsPg]
    // RdsPg.is_dialect: pg_proc exists, rds_tools check
    mock.push_check_exists(Ok(true));   // RdsPg step 1: pg_proc
    mock.push_check_exists(Ok(false));  // RdsPg step 2: rds_tools not found → false

    let result = dialect.try_upgrade(&mut mock).await.unwrap();
    assert_eq!(result, DatabaseDialect::AuroraPg(AuroraPgDialect));
}

#[tokio::test]
async fn test_try_upgrade_from_pg_to_rds_pg_when_aurora_fails() {
    let dialect = DatabaseDialect::Pg(PgDialect);
    let mut mock = MockQueryExecutor::new();
    // PgDialect candidates: [AuroraPg, RdsPg]
    // AuroraPg.is_dialect fails at step 1
    mock.push_check_exists(Ok(false));  // AuroraPg step 1: pg_proc fails

    // RdsPg.is_dialect: pg_proc exists, rds_tools exists
    mock.push_check_exists(Ok(true));   // RdsPg step 1: pg_proc
    mock.push_check_exists(Ok(true));   // RdsPg step 2: rds_tools

    // RdsPg candidates: [AuroraPg]
    // AuroraPg.is_dialect fails
    mock.push_check_exists(Ok(false));  // AuroraPg step 1: pg_proc fails

    let result = dialect.try_upgrade(&mut mock).await.unwrap();
    assert_eq!(result, DatabaseDialect::RdsPg(RdsPgDialect));
}

#[tokio::test]
async fn test_try_upgrade_no_upgrade_available() {
    let dialect = DatabaseDialect::Pg(PgDialect);
    let mut mock = MockQueryExecutor::new();
    // PgDialect candidates: [AuroraPg, RdsPg]
    // AuroraPg.is_dialect fails
    mock.push_check_exists(Ok(false));  // AuroraPg step 1 fails
    // RdsPg.is_dialect fails
    mock.push_check_exists(Ok(false));  // RdsPg step 1 fails

    let result = dialect.try_upgrade(&mut mock).await.unwrap();
    assert_eq!(result, DatabaseDialect::Pg(PgDialect)); // stays as Pg
}

#[tokio::test]
async fn test_try_upgrade_aurora_mysql_has_no_candidates() {
    let dialect = DatabaseDialect::AuroraMysql(AuroraMysqlDialect);
    let mut mock = MockQueryExecutor::new();
    // AuroraMysql has no candidates — should return immediately

    let result = dialect.try_upgrade(&mut mock).await.unwrap();
    assert_eq!(result, DatabaseDialect::AuroraMysql(AuroraMysqlDialect));
    assert_eq!(mock.executed_queries.len(), 0); // no queries executed
}

#[tokio::test]
async fn test_try_upgrade_from_mysql_to_aurora_mysql() {
    let dialect = DatabaseDialect::Mysql(MysqlDialect);
    let mut mock = MockQueryExecutor::new();
    // MysqlDialect candidates: [AuroraMysql, RdsMysql]
    // AuroraMysql.is_dialect: check_exists aurora_version
    mock.push_check_exists(Ok(true));   // AuroraMysql: aurora_version exists

    // AuroraMysql has no candidates → done

    let result = dialect.try_upgrade(&mut mock).await.unwrap();
    assert_eq!(result, DatabaseDialect::AuroraMysql(AuroraMysqlDialect));
}


// ─── guess_from_host tests ───────────────────────────────────────────────────

#[test]
fn test_guess_from_host_aurora_pg_cluster_writer() {
    let (dialect, can_upgrade) = DatabaseDialect::guess_from_host(
        "mydb.cluster-abc123.us-east-1.rds.amazonaws.com",
        true,
    );
    assert_eq!(dialect, DatabaseDialect::AuroraPg(AuroraPgDialect));
    assert!(can_upgrade);
}

#[test]
fn test_guess_from_host_aurora_pg_cluster_reader() {
    let (dialect, can_upgrade) = DatabaseDialect::guess_from_host(
        "mydb.cluster-ro-abc123.us-east-1.rds.amazonaws.com",
        true,
    );
    assert_eq!(dialect, DatabaseDialect::AuroraPg(AuroraPgDialect));
    assert!(can_upgrade);
}

#[test]
fn test_guess_from_host_rds_pg_instance() {
    let (dialect, can_upgrade) = DatabaseDialect::guess_from_host(
        "mydb-instance-1.abc123.us-east-1.rds.amazonaws.com",
        true,
    );
    assert_eq!(dialect, DatabaseDialect::RdsPg(RdsPgDialect));
    assert!(can_upgrade);
}

#[test]
fn test_guess_from_host_plain_pg() {
    let (dialect, can_upgrade) = DatabaseDialect::guess_from_host("localhost", true);
    assert_eq!(dialect, DatabaseDialect::Pg(PgDialect));
    assert!(can_upgrade);
}

#[test]
fn test_guess_from_host_ip_address_pg() {
    let (dialect, can_upgrade) = DatabaseDialect::guess_from_host("192.168.1.1", true);
    assert_eq!(dialect, DatabaseDialect::Pg(PgDialect));
    assert!(can_upgrade);
}

#[test]
fn test_guess_from_host_aurora_mysql_cluster() {
    let (dialect, can_upgrade) = DatabaseDialect::guess_from_host(
        "mydb.cluster-abc123.us-east-1.rds.amazonaws.com",
        false,
    );
    assert_eq!(dialect, DatabaseDialect::AuroraMysql(AuroraMysqlDialect));
    assert!(can_upgrade);
}

#[test]
fn test_guess_from_host_rds_mysql_instance() {
    let (dialect, can_upgrade) = DatabaseDialect::guess_from_host(
        "mydb-instance-1.abc123.us-east-1.rds.amazonaws.com",
        false,
    );
    assert_eq!(dialect, DatabaseDialect::RdsMysql(RdsMysqlDialect));
    assert!(can_upgrade);
}

#[test]
fn test_guess_from_host_plain_mysql() {
    let (dialect, can_upgrade) = DatabaseDialect::guess_from_host("mysql.example.com", false);
    assert_eq!(dialect, DatabaseDialect::Mysql(MysqlDialect));
    assert!(can_upgrade);
}

#[test]
fn test_guess_from_host_global_cluster_pg_no_upgrade() {
    let (dialect, can_upgrade) = DatabaseDialect::guess_from_host(
        "my-global-db.global-abc123.global.rds.amazonaws.com",
        true,
    );
    assert_eq!(dialect, DatabaseDialect::AuroraPg(AuroraPgDialect));
    assert!(!can_upgrade); // global cluster is already the most specific
}

#[test]
fn test_guess_from_host_global_cluster_mysql_no_upgrade() {
    let (dialect, can_upgrade) = DatabaseDialect::guess_from_host(
        "my-global-db.global-abc123.global.rds.amazonaws.com",
        false,
    );
    assert_eq!(dialect, DatabaseDialect::AuroraMysql(AuroraMysqlDialect));
    assert!(!can_upgrade);
}

#[test]
fn test_guess_from_host_china_region_cluster() {
    let (dialect, can_upgrade) = DatabaseDialect::guess_from_host(
        "mydb.cluster-abc123.rds.cn-northwest-1.amazonaws.com.cn",
        true,
    );
    assert_eq!(dialect, DatabaseDialect::AuroraPg(AuroraPgDialect));
    assert!(can_upgrade);
}

#[test]
fn test_guess_from_host_custom_cluster() {
    let (dialect, can_upgrade) = DatabaseDialect::guess_from_host(
        "my-alias.cluster-custom-abc123.us-east-1.rds.amazonaws.com",
        true,
    );
    assert_eq!(dialect, DatabaseDialect::AuroraPg(AuroraPgDialect));
    assert!(can_upgrade);
}
