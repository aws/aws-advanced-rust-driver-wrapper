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

//! Unit tests for Dialect trait implementations — pure methods and async methods
//! using a MockQueryExecutor.

use std::collections::HashSet;
use std::collections::VecDeque;

use async_trait::async_trait;

use crate::database_dialect::query_executor::QueryExecutor;
use crate::database_dialect::{
    AuroraMysqlDialect, AuroraPgDialect, Dialect, MysqlDialect, PgDialect, RdsMysqlDialect,
    RdsPgDialect, TopologyDialect,
};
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

// ─── Pure method tests ───────────────────────────────────────────────────────

/// Helper: returns all dialect instances as (name, Box<dyn Dialect>).
fn all_dialects() -> Vec<(&'static str, Box<dyn Dialect>)> {
    vec![
        ("AuroraPgDialect", Box::new(AuroraPgDialect) as Box<dyn Dialect>),
        ("AuroraMysqlDialect", Box::new(AuroraMysqlDialect) as Box<dyn Dialect>),
        ("PgDialect", Box::new(PgDialect) as Box<dyn Dialect>),
        ("MysqlDialect", Box::new(MysqlDialect) as Box<dyn Dialect>),
        ("RdsPgDialect", Box::new(RdsPgDialect) as Box<dyn Dialect>),
        ("RdsMysqlDialect", Box::new(RdsMysqlDialect) as Box<dyn Dialect>),
    ]
}

#[test]
fn test_default_port_is_nonzero_for_all_dialects() {
    for (name, dialect) in all_dialects() {
        let port = dialect.get_default_port();
        assert!(port > 0, "{name} returned port 0");
    }
}

#[test]
fn test_pg_dialects_use_port_5432() {
    let pg_dialects: Vec<Box<dyn Dialect>> = vec![
        Box::new(AuroraPgDialect),
        Box::new(PgDialect),
        Box::new(RdsPgDialect),
    ];
    for dialect in pg_dialects {
        assert_eq!(dialect.get_default_port(), 5432);
    }
}

#[test]
fn test_mysql_dialects_use_port_3306() {
    let mysql_dialects: Vec<Box<dyn Dialect>> = vec![
        Box::new(AuroraMysqlDialect),
        Box::new(MysqlDialect),
        Box::new(RdsMysqlDialect),
    ];
    for dialect in mysql_dialects {
        assert_eq!(dialect.get_default_port(), 3306);
    }
}

#[test]
fn test_dialect_update_candidates_are_unique_and_nonempty() {
    for (name, dialect) in all_dialects() {
        let candidates = dialect.get_dialect_update_candidates();
        // Each candidate string must be non-empty
        for candidate in candidates {
            assert!(
                !candidate.is_empty(),
                "{name} has an empty dialect update candidate"
            );
        }
        // Candidates must be unique
        let unique: HashSet<&&str> = candidates.iter().collect();
        assert_eq!(
            unique.len(),
            candidates.len(),
            "{name} has duplicate dialect update candidates"
        );
    }
}

#[test]
fn test_aurora_mysql_has_no_update_candidates() {
    let dialect = AuroraMysqlDialect;
    assert!(
        dialect.get_dialect_update_candidates().is_empty(),
        "AuroraMysqlDialect should have no upgrade candidates (it's the top of the chain)"
    );
}

#[test]
fn test_host_alias_query_is_nonempty_for_all_dialects() {
    for (name, dialect) in all_dialects() {
        let query = dialect.get_host_alias_query();
        assert!(
            !query.is_empty(),
            "{name} returned empty host alias query"
        );
    }
}

#[test]
fn test_server_version_query_is_nonempty_for_all_dialects() {
    for (name, dialect) in all_dialects() {
        let query = dialect.get_server_version_query();
        assert!(
            !query.is_empty(),
            "{name} returned empty server version query"
        );
    }
}

#[test]
fn test_topology_dialect_methods_return_nonempty_strings() {
    let topology_dialects: Vec<(&str, Box<dyn TopologyDialect>)> = vec![
        ("AuroraPgDialect", Box::new(AuroraPgDialect) as Box<dyn TopologyDialect>),
        ("AuroraMysqlDialect", Box::new(AuroraMysqlDialect) as Box<dyn TopologyDialect>),
    ];
    for (name, dialect) in &topology_dialects {
        assert!(
            !dialect.topology_query().is_empty(),
            "{name} returned empty topology query"
        );
        assert!(
            !dialect.writer_id_query().is_empty(),
            "{name} returned empty writer ID query"
        );
    }
}

// ─── Async method tests using MockQueryExecutor ──────────────────────────────

#[tokio::test]
async fn test_get_host_role_maps_true_to_reader_for_pg_dialects() {
    let pg_dialects: Vec<Box<dyn Dialect>> = vec![
        Box::new(AuroraPgDialect),
        Box::new(PgDialect),
        Box::new(RdsPgDialect),
    ];
    for dialect in pg_dialects {
        let mut mock = MockQueryExecutor::new();
        mock.push_query_bool(Ok(Some(true)));
        let role = dialect.get_host_role(&mut mock).await.unwrap();
        assert_eq!(role, HostRole::Reader);
    }
}

#[tokio::test]
async fn test_get_host_role_maps_false_to_writer_for_pg_dialects() {
    let pg_dialects: Vec<Box<dyn Dialect>> = vec![
        Box::new(AuroraPgDialect),
        Box::new(PgDialect),
        Box::new(RdsPgDialect),
    ];
    for dialect in pg_dialects {
        let mut mock = MockQueryExecutor::new();
        mock.push_query_bool(Ok(Some(false)));
        let role = dialect.get_host_role(&mut mock).await.unwrap();
        assert_eq!(role, HostRole::Writer);
    }
}

#[tokio::test]
async fn test_get_host_role_maps_true_to_reader_for_mysql_dialects() {
    let mysql_dialects: Vec<Box<dyn Dialect>> = vec![
        Box::new(AuroraMysqlDialect),
        Box::new(MysqlDialect),
        Box::new(RdsMysqlDialect),
    ];
    for dialect in mysql_dialects {
        let mut mock = MockQueryExecutor::new();
        mock.push_query_bool(Ok(Some(true)));
        let role = dialect.get_host_role(&mut mock).await.unwrap();
        assert_eq!(role, HostRole::Reader);
    }
}

#[tokio::test]
async fn test_get_host_role_maps_false_to_writer_for_mysql_dialects() {
    let mysql_dialects: Vec<Box<dyn Dialect>> = vec![
        Box::new(AuroraMysqlDialect),
        Box::new(MysqlDialect),
        Box::new(RdsMysqlDialect),
    ];
    for dialect in mysql_dialects {
        let mut mock = MockQueryExecutor::new();
        mock.push_query_bool(Ok(Some(false)));
        let role = dialect.get_host_role(&mut mock).await.unwrap();
        assert_eq!(role, HostRole::Writer);
    }
}

#[tokio::test]
async fn test_get_host_role_returns_error_on_none() {
    for (name, dialect) in all_dialects() {
        let mut mock = MockQueryExecutor::new();
        mock.push_query_bool(Ok(None));
        // For MysqlDialect, is_dialect uses query_string, but get_host_role uses query_bool
        let result = dialect.get_host_role(&mut mock).await;
        assert!(result.is_err(), "{name} should error when query returns None");
    }
}

#[tokio::test]
async fn test_get_host_id_preserves_returned_string_pair() {
    for (name, dialect) in all_dialects() {
        let mut mock = MockQueryExecutor::new();
        let expected = ("instance-1".to_string(), "instance-1.cluster.rds.amazonaws.com".to_string());
        mock.push_query_string_pair(Ok(Some(expected.clone())));
        let result = dialect.get_host_id(&mut mock).await.unwrap();
        assert_eq!(
            result,
            Some(expected),
            "{name} did not preserve the string pair from executor"
        );
    }
}

#[tokio::test]
async fn test_get_host_id_returns_none_when_executor_returns_none() {
    for (name, dialect) in all_dialects() {
        let mut mock = MockQueryExecutor::new();
        mock.push_query_string_pair(Ok(None));
        let result = dialect.get_host_id(&mut mock).await.unwrap();
        assert_eq!(result, None, "{name} should return None when executor returns None");
    }
}

#[tokio::test]
async fn test_aurora_pg_is_dialect_short_circuits_on_first_failure() {
    let dialect = AuroraPgDialect;
    let mut mock = MockQueryExecutor::new();
    // Step 1 fails: pg_proc doesn't exist
    mock.push_check_exists(Ok(false));
    // Steps 2 and 3 should NOT be called

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(!result);
    // Only 1 query should have been executed
    assert_eq!(mock.executed_queries.len(), 1);
}

#[tokio::test]
async fn test_aurora_pg_is_dialect_short_circuits_on_second_failure() {
    let dialect = AuroraPgDialect;
    let mut mock = MockQueryExecutor::new();
    // Step 1 passes
    mock.push_check_exists(Ok(true));
    // Step 2 fails: aurora_stat_utils not found
    mock.push_query_bool(Ok(Some(false)));
    // Step 3 should NOT be called

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(!result);
    // Only 2 queries should have been executed
    assert_eq!(mock.executed_queries.len(), 2);
}

#[tokio::test]
async fn test_aurora_pg_is_dialect_succeeds_when_all_checks_pass() {
    let dialect = AuroraPgDialect;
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
    let dialect = RdsPgDialect;
    let mut mock = MockQueryExecutor::new();
    // Step 1 fails: pg_proc doesn't exist
    mock.push_check_exists(Ok(false));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(!result);
    assert_eq!(mock.executed_queries.len(), 1);
}

#[tokio::test]
async fn test_rds_pg_is_dialect_succeeds_when_all_checks_pass() {
    let dialect = RdsPgDialect;
    let mut mock = MockQueryExecutor::new();
    // Step 1: pg_proc exists
    mock.push_check_exists(Ok(true));
    // Step 2: rds_tools extension exists (without aurora_stat_utils)
    mock.push_check_exists(Ok(true));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(result);
    assert_eq!(mock.executed_queries.len(), 2);
}

#[tokio::test]
async fn test_rds_mysql_is_dialect_short_circuits_on_wrong_version() {
    let dialect = RdsMysqlDialect;
    let mut mock = MockQueryExecutor::new();
    // Step 1: version_comment is not "Source distribution"
    mock.push_query_string(Ok(Some("MySQL Community Server".to_string())));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(!result);
    assert_eq!(mock.executed_queries.len(), 1);
}

#[tokio::test]
async fn test_rds_mysql_is_dialect_succeeds_when_all_checks_pass() {
    let dialect = RdsMysqlDialect;
    let mut mock = MockQueryExecutor::new();
    // Step 1: version_comment = "Source distribution"
    mock.push_query_string(Ok(Some("Source distribution".to_string())));
    // Step 2: report_host is empty
    mock.push_query_string(Ok(Some(String::new())));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(result);
    assert_eq!(mock.executed_queries.len(), 2);
}

#[tokio::test]
async fn test_mysql_is_dialect_returns_true_for_mysql_version() {
    let dialect = MysqlDialect;
    let mut mock = MockQueryExecutor::new();
    mock.push_query_string(Ok(Some("MySQL Community Server - GPL".to_string())));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(result);
}

#[tokio::test]
async fn test_mysql_is_dialect_returns_false_for_non_mysql_version() {
    let dialect = MysqlDialect;
    let mut mock = MockQueryExecutor::new();
    mock.push_query_string(Ok(Some("MariaDB Server".to_string())));

    let result = dialect.is_dialect(&mut mock).await.unwrap();
    assert!(!result);
}

#[tokio::test]
async fn test_aurora_mysql_is_dialect_delegates_to_check_exists() {
    let dialect = AuroraMysqlDialect;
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
        // Verify existing values unchanged
        assert_eq!(props.get("host"), Some("localhost"), "{name} changed 'host' property");
        assert_eq!(props.get("port"), Some("5432"), "{name} changed 'port' property");
    }
}

// ─── Object safety and trait composition tests ───────────────────────────────

#[test]
fn test_box_dyn_dialect_compiles_and_is_usable() {
    let dialect: Box<dyn Dialect> = Box::new(AuroraPgDialect);
    // Can call pure methods through trait object
    assert_eq!(dialect.get_default_port(), 5432);
    assert!(!dialect.get_host_alias_query().is_empty());
}

#[test]
fn test_box_dyn_topology_dialect_compiles_and_super_trait_accessible() {
    let dialect: Box<dyn TopologyDialect> = Box::new(AuroraPgDialect);
    // TopologyDialect methods
    assert!(!dialect.topology_query().is_empty());
    assert!(!dialect.writer_id_query().is_empty());
    // Dialect (super-trait) methods accessible
    assert_eq!(dialect.get_default_port(), 5432);
    assert!(!dialect.get_host_alias_query().is_empty());
}

#[test]
fn test_box_dyn_query_executor_compiles() {
    let mut mock = MockQueryExecutor::new();
    // Verify we can create a trait object reference
    let _executor: &mut dyn QueryExecutor = &mut mock;
}

#[tokio::test]
async fn test_dyn_query_executor_can_be_passed_to_dialect_async_methods() {
    let dialect: Box<dyn Dialect> = Box::new(PgDialect);
    let mut mock = MockQueryExecutor::new();
    mock.push_query_bool(Ok(Some(true)));

    // Pass &mut dyn QueryExecutor to dialect async method
    let executor: &mut dyn QueryExecutor = &mut mock;
    let role = dialect.get_host_role(executor).await.unwrap();
    assert_eq!(role, HostRole::Reader);
}
