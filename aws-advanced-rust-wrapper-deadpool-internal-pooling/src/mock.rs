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

//! Shared test fakes for the crate's `PooledDialect` scenarios.
//!
//! One configurable `MockDialect` (plus its `MockUnit`/`MockWrapper`/`MockExecutor`)
//! covers every test module here: credential-freshness assertions, success/failure
//! checkout paths, and recycle delegation. Constructors (`ok`, `failing_create`,
//! `failing_recycle`) and the `last_opened_password` recorder select the scenario.
//
// TODO: promote these fakes to a shared cross-crate mock crate. For now they live
// here to avoid the #[cfg(test)] cross-crate visibility limitation.

use std::sync::{Arc, Mutex};

use aws_advanced_rust_wrapper_core::client_wrapper::{
    ClientWrapper, SessionStateMutable, SessionValues,
};
use aws_advanced_rust_wrapper_core::database_dialect::TopologyInfo;
use aws_advanced_rust_wrapper_core::database_dialect::dialect::DatabaseDialectType;
use aws_advanced_rust_wrapper_core::db_method::DBMethod;
use aws_advanced_rust_wrapper_core::driver_dialect::{
    CreatePooledFuture, CreateWrapperFuture, DatabaseFamily, DriverDialect, QueryExecutor,
    RecyclePooledFuture, SqlValue, WrapperInner,
};
use aws_advanced_rust_wrapper_core::errors::DriverError;
use aws_advanced_rust_wrapper_core::host_info::HostSpec;
use aws_advanced_rust_wrapper_core::property_definition::PASSWORD;
use aws_advanced_rust_wrapper_core::{Error, PooledConn, PooledDialect, Properties};

/// Recorder for the password a `create_pooled` call observed, shared with tests.
pub type PasswordRecorder = Arc<Mutex<Option<String>>>;

/// The pooled unit. It is its own inner connection, so `pooled_inner_mut` returns
/// `unit` directly. `opened_password` records the credentials `create_pooled` saw
/// and `recycled` flags a completed recycle; provider/parity tests ignore both.
///
/// `fail_recycle` is stamped from the dialect at create time because `recycle_pooled`
/// is a `self`-less associated function and cannot read the dialect's config directly;
/// carrying the flag on the unit lets one `MockDialect` drive the recycle outcome.
#[derive(Debug)]
pub struct MockUnit {
    pub opened_password: Option<String>,
    pub recycled: bool,
    fail_recycle: bool,
}

/// The wrapper's pooled variant holds the neutral boxed guard. Dropping the wrapper
/// drops the guard, returning the checkout to its pool by RAII.
pub enum MockWrapper {
    Pooled(Box<dyn PooledConn<MockUnit>>, SessionValues),
}

impl std::fmt::Debug for MockWrapper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MockWrapper::Pooled")
    }
}

impl SessionStateMutable for MockWrapper {
    fn session_values(&self) -> &SessionValues {
        match self {
            MockWrapper::Pooled(_, values) => values,
        }
    }
    fn session_values_mut(&mut self) -> &mut SessionValues {
        match self {
            MockWrapper::Pooled(_, values) => values,
        }
    }
}

impl ClientWrapper for MockWrapper {
    type Inner = MockUnit;
    fn inner_mut(&mut self) -> &mut Self::Inner {
        match self {
            MockWrapper::Pooled(guard, _) => guard.inner_mut(),
        }
    }
    fn rollback(&mut self) -> aws_advanced_rust_wrapper_core::client_wrapper::RollbackFuture<'_> {
        unimplemented!("MockWrapper::rollback is not needed for the pooling tests")
    }
    /// Forwarded to the pool guard, as the driver wrappers do, so the pooling
    /// tests see the same discard-on-drop behavior as a real connection.
    fn abandon_signal(
        &self,
    ) -> Option<aws_advanced_rust_wrapper_core::client_wrapper::AbandonSignal> {
        match self {
            MockWrapper::Pooled(guard, _) => guard.abandon_signal(),
        }
    }
}

/// A `QueryExecutor` whose methods the pooling tests do not exercise.
pub struct MockExecutor;

#[async_trait::async_trait]
impl QueryExecutor for MockExecutor {
    async fn check_exists(&mut self, _sql: &str) -> Result<bool, DriverError> {
        unimplemented!("MockExecutor::check_exists is not needed for the pooling tests")
    }
    async fn check_writer_id_exists(
        &mut self,
        _sql: &str,
        _dialect_type: DatabaseDialectType,
    ) -> Result<bool, DriverError> {
        unimplemented!("MockExecutor::check_writer_id_exists is not needed for the pooling tests")
    }
    async fn query_bool(&mut self, _sql: &str) -> Result<Option<bool>, DriverError> {
        unimplemented!("MockExecutor::query_bool is not needed for the pooling tests")
    }
    async fn query_int(&mut self, _sql: &str) -> Result<Option<i64>, DriverError> {
        unimplemented!("MockExecutor::query_int is not needed for the pooling tests")
    }
    async fn query_string(&mut self, _sql: &str) -> Result<Option<String>, DriverError> {
        unimplemented!("MockExecutor::query_string is not needed for the pooling tests")
    }
    async fn query_string_pair(
        &mut self,
        _sql: &str,
    ) -> Result<Option<(String, String)>, DriverError> {
        unimplemented!("MockExecutor::query_string_pair is not needed for the pooling tests")
    }
    async fn query_rows(&mut self, _sql: &str) -> Result<Vec<Vec<SqlValue>>, DriverError> {
        unimplemented!("MockExecutor::query_rows is not needed for the pooling tests")
    }
    async fn query_topology(
        &mut self,
        _topology_info: TopologyInfo,
        _pattern: &str,
        _port: u16,
        _dialect_type: DatabaseDialectType,
    ) -> Result<Vec<HostSpec>, DriverError> {
        unimplemented!("MockExecutor::query_topology is not needed for the pooling tests")
    }
}

/// A configurable fake `PooledDialect` covering all pooling test scenarios.
///
/// `create_pooled` records the observed password into `last_opened_password` and
/// returns `Ok` (or `Err` when `fail_create`). `recycle_pooled` sets `recycled` and
/// returns `Ok` (or a configuration error when `fail_recycle`). `Clone` is required
/// because the provider clones the dialect per pool; the recorder handle clones with
/// it so tests keep observing the same cell.
#[derive(Debug, Clone)]
pub struct MockDialect {
    fail_create: bool,
    fail_recycle: bool,
    last_opened_password: PasswordRecorder,
}

impl MockDialect {
    /// A dialect whose create and recycle both succeed.
    pub fn ok() -> Self {
        Self {
            fail_create: false,
            fail_recycle: false,
            last_opened_password: Arc::new(Mutex::new(None)),
        }
    }

    /// A dialect whose `create_pooled` always fails.
    pub fn failing_create() -> Self {
        Self {
            fail_create: true,
            ..Self::ok()
        }
    }

    /// A dialect whose `recycle_pooled` always fails.
    pub fn failing_recycle() -> Self {
        Self {
            fail_recycle: true,
            ..Self::ok()
        }
    }

    /// A clone of the recorder holding the password the last `create_pooled` saw.
    pub fn last_opened_password(&self) -> PasswordRecorder {
        Arc::clone(&self.last_opened_password)
    }
}

impl DriverDialect for MockDialect {
    type Wrapper = MockWrapper;
    type Executor<'a> = MockExecutor;

    fn database_family(&self) -> DatabaseFamily {
        DatabaseFamily::Postgres
    }
    fn create_client_wrapper(&self, _props: &Properties) -> CreateWrapperFuture<'_, Self::Wrapper> {
        unimplemented!("MockDialect::create_client_wrapper is not needed for the pooling tests")
    }
    fn query_executor<'a>(&self, _wrapper: &'a mut Self::Wrapper) -> Self::Executor<'a> {
        MockExecutor
    }
    fn execute_sql_methods(&self) -> Vec<DBMethod> {
        Vec::new()
    }
    fn open_transaction_methods(&self) -> Vec<DBMethod> {
        Vec::new()
    }
    fn close_transaction_methods(&self) -> Vec<DBMethod> {
        Vec::new()
    }
    fn network_bound_methods(&self) -> &'static [&'static str] {
        &[]
    }
}

impl PooledDialect for MockDialect {
    type Pooled = MockUnit;

    fn create_pooled<'a>(&'a self, props: &'a Properties) -> CreatePooledFuture<'a, Self::Pooled> {
        let fail = self.fail_create;
        let observed = PASSWORD.get_string(props).map(str::to_string);
        let recorder = Arc::clone(&self.last_opened_password);
        let fail_recycle = self.fail_recycle;
        Box::pin(async move {
            *recorder.lock().unwrap() = observed.clone();
            if fail {
                Err(Error::configuration("create failed"))
            } else {
                Ok(MockUnit {
                    opened_password: observed,
                    recycled: false,
                    fail_recycle,
                })
            }
        })
    }

    fn recycle_pooled(conn: &mut Self::Pooled) -> RecyclePooledFuture<'_> {
        // `recycle_pooled` is `self`-less, so the failure outcome rides on the unit's
        // `fail_recycle` flag stamped by `create_pooled` from the dialect's config.
        Box::pin(async move {
            conn.recycled = true;
            if conn.fail_recycle {
                Err(Error::configuration("dead connection"))
            } else {
                Ok(())
            }
        })
    }

    fn wrap_pooled(guard: Box<dyn PooledConn<WrapperInner<Self>>>) -> Self::Wrapper {
        MockWrapper::Pooled(guard, SessionValues::default())
    }

    fn pooled_inner_mut(unit: &mut Self::Pooled) -> &mut WrapperInner<Self> {
        unit
    }
}
