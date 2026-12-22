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

//! Shared mock types for plugin chain builder tests.
//!
//! # Design
//!
//! - `MockDialect` + `MockWrapper` + `MockExecutor`: Hand-written because `DriverDialect`
//!   has associated types and a GAT (`Executor<'a>`) that `mockall` cannot handle.
//! - `MockParser`: Hand-written because `ConnectionStringParser` requires `Debug` and
//!   provides a deterministic `build_url` format used by tests.
//! - For service stubs (`StorageService`, `MonitorService`, `EventPublisher`),
//!   the concrete no-op implementations can be used directly in tests — no mocking needed.

use crate::client_wrapper::{ClientWrapper, SessionStateMutable, SessionValues, TransactionState};
use crate::connection_props::ConnectionStringParser;
use crate::database_dialect::TopologyInfo;
use crate::database_dialect::dialect::DatabaseDialectType;
use crate::db_method::{self, DBMethod};
use crate::driver_dialect::{CreateWrapperFuture, DatabaseFamily, DriverDialect, SqlValue};
use crate::errors::{DriverError, ErrorInfo};
use crate::host_info::HostSpec;
use crate::properties::Properties;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

// ─── DriverDialect mock (requires hand-written due to GAT) ──────────────────

#[derive(Debug)]
pub struct MockWrapper {
    inner: Vec<u8>,
    transaction_state: TransactionState,
    session_values: SessionValues,
    abandon: Option<crate::client_wrapper::AbandonSignal>,
    /// Number of `set_read_only` calls, shared so a test can read it after the
    /// wrapper is dropped.
    read_only_calls: Arc<AtomicUsize>,
    /// Whether `set_read_only` never completes, like a connection that stopped
    /// responding.
    read_only_hangs: bool,
    /// Stands in for the moment a real driver opened the socket, so a test on a
    /// paused clock can age one wrapper without aging another.
    created_at: Instant,
}

impl MockWrapper {
    /// The identity bytes tests push into the wrapper, readable through `&self`.
    pub fn inner(&self) -> &[u8] {
        &self.inner
    }

    pub fn new() -> Self {
        Self {
            inner: Vec::new(),
            transaction_state: TransactionState::None,
            session_values: SessionValues::default(),
            abandon: None,
            read_only_calls: Arc::default(),
            read_only_hangs: false,
            created_at: Instant::now(),
        }
    }

    /// A wrapper that reports an open transaction, so tests can drive the
    /// mid-transaction paths through the plugin service.
    pub fn in_transaction() -> Self {
        Self::new().with_transaction_state(TransactionState::Active)
    }

    /// A wrapper that reports `signal` as its abandon signal.
    pub fn with_abandon_signal(signal: crate::client_wrapper::AbandonSignal) -> Self {
        Self {
            abandon: Some(signal),
            ..Self::new()
        }
    }

    pub fn with_transaction_state(mut self, state: TransactionState) -> Self {
        self.transaction_state = state;
        self
    }

    /// Track `read_only` as the connection's local value.
    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.session_values.read_only = Some(read_only);
        self
    }

    /// Make `set_read_only` never complete from now on.
    pub fn hang_read_only(&mut self) {
        self.read_only_hangs = true;
    }

    /// The shared count of `set_read_only` calls.
    pub fn read_only_calls(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.read_only_calls)
    }
}

impl SessionStateMutable for MockWrapper {
    fn session_values(&self) -> &SessionValues {
        &self.session_values
    }
    fn session_values_mut(&mut self) -> &mut SessionValues {
        &mut self.session_values
    }
    fn set_read_only(&mut self, _read_only: bool) -> crate::client_wrapper::SessionStateFuture<'_> {
        self.read_only_calls.fetch_add(1, Ordering::SeqCst);
        let hangs = self.read_only_hangs;
        Box::pin(async move {
            if hangs {
                std::future::pending::<()>().await;
            }
            Ok(())
        })
    }
}

impl ClientWrapper for MockWrapper {
    type Inner = Vec<u8>;
    fn inner_mut(&mut self) -> &mut Self::Inner {
        &mut self.inner
    }
    fn transaction_state(&self) -> TransactionState {
        self.transaction_state
    }
    fn set_transaction_state(&mut self, state: TransactionState) {
        self.transaction_state = state;
    }
    fn rollback(&mut self) -> crate::client_wrapper::RollbackFuture<'_> {
        self.transaction_state = TransactionState::None;
        Box::pin(async { Ok(()) })
    }
    fn abandon_signal(&self) -> Option<crate::client_wrapper::AbandonSignal> {
        self.abandon.clone()
    }
    fn created_at(&self) -> Option<Instant> {
        Some(self.created_at)
    }
}
#[derive(Debug, Clone)]
pub struct MockDialect;

pub struct MockExecutor;

#[async_trait::async_trait]
impl crate::driver_dialect::QueryExecutor for MockExecutor {
    async fn check_exists(&mut self, _sql: &str) -> Result<bool, DriverError> {
        todo!("MockExecutor::check_exists")
    }
    async fn check_writer_id_exists(
        &mut self,
        _sql: &str,
        _dialect_type: DatabaseDialectType,
    ) -> Result<bool, DriverError> {
        todo!("MockExecutor::check_writer_id_exists")
    }
    async fn query_bool(&mut self, _sql: &str) -> Result<Option<bool>, DriverError> {
        todo!("MockExecutor::query_bool")
    }
    async fn query_int(&mut self, _sql: &str) -> Result<Option<i64>, DriverError> {
        todo!("MockExecutor::query_int")
    }
    async fn query_string(&mut self, _sql: &str) -> Result<Option<String>, DriverError> {
        todo!("MockExecutor::query_string")
    }
    async fn query_string_pair(
        &mut self,
        _sql: &str,
    ) -> Result<Option<(String, String)>, DriverError> {
        todo!("MockExecutor::query_string_pair")
    }
    async fn query_rows(&mut self, _sql: &str) -> Result<Vec<Vec<SqlValue>>, DriverError> {
        todo!("MockExecutor::query_rows")
    }
    async fn query_topology(
        &mut self,
        _topology_info: TopologyInfo,
        _pattern: &str,
        _port: u16,
        _dialect_type: DatabaseDialectType,
    ) -> Result<Vec<HostSpec>, DriverError> {
        todo!("MockExecutor::query_topology")
    }
}

impl DriverDialect for MockDialect {
    type Wrapper = MockWrapper;
    type Executor<'a> = MockExecutor;

    fn database_family(&self) -> DatabaseFamily {
        DatabaseFamily::Postgres
    }

    fn create_client_wrapper(&self, _props: &Properties) -> CreateWrapperFuture<'_, Self::Wrapper> {
        Box::pin(async { Ok(MockWrapper::new()) })
    }

    fn query_executor<'a>(&self, _wrapper: &'a mut Self::Wrapper) -> Self::Executor<'a> {
        MockExecutor
    }

    fn execute_sql_methods(&self) -> Vec<DBMethod> {
        vec![DBMethod::new(
            db_method::EXECUTE,
            false,
            false,
            false,
            false,
        )]
    }

    fn open_transaction_methods(&self) -> Vec<DBMethod> {
        vec![DBMethod::new(db_method::BEGIN, false, false, false, false)]
    }

    fn close_transaction_methods(&self) -> Vec<DBMethod> {
        vec![
            DBMethod::new(db_method::COMMIT, false, false, false, false),
            DBMethod::new(db_method::ROLLBACK, false, false, false, false),
        ]
    }

    fn network_bound_methods(&self) -> &'static [&'static str] {
        &[
            db_method::EXECUTE,
            db_method::BEGIN,
            db_method::COMMIT,
            db_method::ROLLBACK,
        ]
    }
}

// ─── Scripted DriverDialect (drives host-role queries in plugin tests) ───────

/// Queue of answers handed to `query_bool`, which is what every dialect's
/// `host_role` calls: `true` means the connection is on a reader, `false` a writer.
pub type BoolScript = Arc<Mutex<VecDeque<bool>>>;

/// A [`DriverDialect`] whose executor replays a scripted sequence of `query_bool`
/// answers, letting tests control what role a connection reports.
///
/// Separate from [`MockDialect`] so that unit struct stays usable as a plain value.
#[derive(Debug, Clone, Default)]
pub struct ScriptedDialect {
    pub query_bool_script: BoolScript,
    /// `create_client_wrapper` fails for a connection whose `host` property equals any of
    /// these, letting tests force connect failures to specific hosts.
    pub fail_connect_hosts: Vec<String>,
    /// SQL state carried by the scripted connect failures (e.g. `28P01` to simulate a
    /// login error). `None` produces a failure with no error info.
    pub fail_connect_sql_state: Option<String>,
    /// Every host a connection was attempted to, in order (failed attempts included).
    /// Shared across clones so a test can read it after handing the dialect off.
    pub connect_attempts: Arc<Mutex<Vec<String>>>,
}

impl ScriptedDialect {
    /// Create a dialect that reports the given roles, in order, one per `host_role` call.
    pub fn with_roles(is_reader: impl IntoIterator<Item = bool>) -> Self {
        Self {
            query_bool_script: Arc::new(Mutex::new(is_reader.into_iter().collect())),
            fail_connect_hosts: Vec::new(),
            fail_connect_sql_state: None,
            connect_attempts: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// The hosts connections were attempted to so far, in order.
    pub fn attempted_hosts(&self) -> Vec<String> {
        self.connect_attempts.lock().unwrap().clone()
    }

    /// Make `create_client_wrapper` fail when connecting to `host`. Chain calls to fail
    /// several hosts. Used to simulate a connection open that cannot be established to
    /// particular instances.
    pub fn failing_connect_to(mut self, host: impl Into<String>) -> Self {
        self.fail_connect_hosts.push(host.into());
        self
    }

    /// Give the scripted connect failures a SQL state, so they classify as that error
    /// category (e.g. `28P01` for a Postgres login failure).
    pub fn failing_connect_with_sql_state(mut self, sql_state: impl Into<String>) -> Self {
        self.fail_connect_sql_state = Some(sql_state.into());
        self
    }
}

pub struct ScriptedExecutor {
    script: BoolScript,
}

#[async_trait::async_trait]
impl crate::driver_dialect::QueryExecutor for ScriptedExecutor {
    async fn check_exists(&mut self, _sql: &str) -> Result<bool, DriverError> {
        Ok(true)
    }
    async fn check_writer_id_exists(
        &mut self,
        _sql: &str,
        _dialect_type: DatabaseDialectType,
    ) -> Result<bool, DriverError> {
        Ok(true)
    }
    async fn query_bool(&mut self, _sql: &str) -> Result<Option<bool>, DriverError> {
        Ok(self.script.lock().unwrap().pop_front())
    }
    async fn query_int(&mut self, _sql: &str) -> Result<Option<i64>, DriverError> {
        Ok(None)
    }
    async fn query_string(&mut self, _sql: &str) -> Result<Option<String>, DriverError> {
        Ok(None)
    }
    async fn query_string_pair(
        &mut self,
        _sql: &str,
    ) -> Result<Option<(String, String)>, DriverError> {
        Ok(None)
    }
    async fn query_rows(&mut self, _sql: &str) -> Result<Vec<Vec<SqlValue>>, DriverError> {
        Ok(Vec::new())
    }
    async fn query_topology(
        &mut self,
        _topology_info: TopologyInfo,
        _pattern: &str,
        _port: u16,
        _dialect_type: DatabaseDialectType,
    ) -> Result<Vec<HostSpec>, DriverError> {
        Ok(Vec::new())
    }
}

impl DriverDialect for ScriptedDialect {
    type Wrapper = MockWrapper;
    type Executor<'a> = ScriptedExecutor;

    fn database_family(&self) -> DatabaseFamily {
        DatabaseFamily::Postgres
    }

    fn create_client_wrapper(&self, props: &Properties) -> CreateWrapperFuture<'_, Self::Wrapper> {
        // Record the attempt, then fail the open when the target host is one of the
        // configured failing hosts.
        if let Some(host) = props.get("host") {
            self.connect_attempts.lock().unwrap().push(host.to_string());
        }
        let fail = props
            .get("host")
            .is_some_and(|host| self.fail_connect_hosts.iter().any(|h| h == host));
        let sql_state = self.fail_connect_sql_state.clone();
        Box::pin(async move {
            if fail {
                let err = std::io::Error::other("scripted connect failure");
                return Err(match sql_state {
                    Some(state) => DriverError::new(
                        err,
                        ErrorInfo {
                            sql_state: Some(state),
                            error_code: None,
                        },
                    ),
                    None => DriverError::without_info(err),
                });
            }
            Ok(MockWrapper::new())
        })
    }

    fn query_executor<'a>(&self, _wrapper: &'a mut Self::Wrapper) -> Self::Executor<'a> {
        ScriptedExecutor {
            script: Arc::clone(&self.query_bool_script),
        }
    }

    fn execute_sql_methods(&self) -> Vec<DBMethod> {
        vec![DBMethod::new("execute", false, false, false, false)]
    }

    fn open_transaction_methods(&self) -> Vec<DBMethod> {
        vec![DBMethod::new("begin", false, false, false, false)]
    }

    fn close_transaction_methods(&self) -> Vec<DBMethod> {
        vec![
            DBMethod::new("commit", false, false, false, false),
            DBMethod::new("rollback", false, false, false, false),
        ]
    }

    fn network_bound_methods(&self) -> &'static [&'static str] {
        &[
            db_method::EXECUTE,
            db_method::BEGIN,
            db_method::COMMIT,
            db_method::ROLLBACK,
        ]
    }
}

// ─── ConnectionStringParser mock (needs Debug + deterministic build_url) ─────

// Reusable test mock; not all test binaries construct it.
#[allow(dead_code)]
#[derive(Debug)]
pub struct MockParser;

impl ConnectionStringParser for MockParser {
    fn parse(&self, url: &str) -> Result<Properties, Box<dyn std::error::Error + Send + Sync>> {
        // Extract host and port from a `mock://host:port` URL (the shape `build_url`
        // produces) into properties, so a parsed connection carries its target host —
        // matching what a real parser does and what host-aware test hooks rely on.
        let mut props = Properties::new();
        if let Some(rest) = url.strip_prefix("mock://") {
            let (host, port) = rest.rsplit_once(':').unwrap_or((rest, ""));
            if !host.is_empty() {
                props.set("host", host);
            }
            if !port.is_empty() {
                props.set("port", port);
            }
        }
        Ok(props)
    }

    fn build_url(&self, _props: &Properties, host: &str, port: u16) -> String {
        format!("mock://{}:{}", host, port)
    }
}
