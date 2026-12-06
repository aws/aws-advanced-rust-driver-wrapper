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
use crate::errors::plugin_error::DriverError;
use crate::host_info::HostSpec;
use crate::properties::Properties;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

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
}

impl MockWrapper {
    pub fn new() -> Self {
        Self {
            inner: Vec::new(),
            transaction_state: TransactionState::None,
            session_values: SessionValues::default(),
            abandon: None,
            read_only_calls: Arc::default(),
            read_only_hangs: false,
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
}

impl ScriptedDialect {
    /// Create a dialect that reports the given roles, in order, one per `host_role` call.
    pub fn with_roles(is_reader: impl IntoIterator<Item = bool>) -> Self {
        Self {
            query_bool_script: Arc::new(Mutex::new(is_reader.into_iter().collect())),
        }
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

    fn create_client_wrapper(&self, _props: &Properties) -> CreateWrapperFuture<'_, Self::Wrapper> {
        Box::pin(async { Ok(MockWrapper::new()) })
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
    fn parse(&self, _url: &str) -> Result<Properties, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Properties::new())
    }

    fn build_url(&self, _props: &Properties, host: &str, port: u16) -> String {
        format!("mock://{}:{}", host, port)
    }
}
