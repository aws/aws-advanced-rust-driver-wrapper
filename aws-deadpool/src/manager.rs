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

//! The deadpool `Manager` that opens and recycles raw pooled connections.
//!
//! `WrapperManager<D>` is fully datasource-generic: `type Type = D::Pooled`, naming
//! no concrete driver type. `create` opens a raw physical connection through the
//! dialect's pooled-connect seam (no plugin chain, no provider — non-recursion is
//! inherent), applying the manager's interior-mutable current credentials. `recycle`
//! delegates to the dialect's recycle seam on the next checkout. Nothing runs on
//! return: the checked-out guard returns to the pool by RAII when it drops.

use std::sync::Mutex;

use aws_advanced_rust_driver_wrapper_core::property_definition::{PASSWORD, USER};
use aws_advanced_rust_driver_wrapper_core::{PluginError, PooledDialect, Properties};
use deadpool::managed::{Manager, Metrics, RecycleError, RecycleResult};

/// The credentials the manager applies when opening a raw connection.
///
/// Cloned out from under the lock before opening so the lock is never held across
/// the raw connect. Kept minimal: the user and the password/token that a plugin
/// running above the pool stamps into `props` before each checkout.
#[derive(Debug, Clone, Default)]
pub struct Credentials {
    user: Option<String>,
    password: Option<String>,
}

impl Credentials {
    /// Read the current user/password from a property bag.
    pub fn from_props(props: &Properties) -> Self {
        Self {
            user: USER.get_string(props).map(str::to_string),
            password: PASSWORD.get_string(props).map(str::to_string),
        }
    }

    /// Overlay these credentials onto a copy of the given base properties.
    fn overlay(&self, base: &Properties) -> Properties {
        let mut props = base.clone();
        if let Some(user) = &self.user {
            USER.set(&mut props, user.clone());
        }
        if let Some(password) = &self.password {
            PASSWORD.set(&mut props, password.clone());
        }
        props
    }
}

/// The deadpool `Manager` for one host's pool.
pub struct WrapperManager<D: PooledDialect> {
    dialect: D,
    // Static connection props (URL, host, port, database, non-secret settings) that
    // the current credentials are overlaid onto before each raw connect.
    base_props: Properties,
    // Interior-mutable so `connect` can refresh it before `pool.get()` and `create`
    // reads the freshest value rather than a construction-time snapshot.
    current_credentials: Mutex<Credentials>,
}

impl<D: PooledDialect> WrapperManager<D> {
    /// Build a manager for one host. `base_props` must carry the connection target
    /// (host, port, database, etc.) that `create_pooled` reads. Current credentials
    /// are initialized from `base_props`.
    pub fn new(dialect: D, base_props: Properties) -> Self {
        let current_credentials = Mutex::new(Credentials::from_props(&base_props));
        Self {
            dialect,
            base_props,
            current_credentials,
        }
    }

    /// Refresh the current credentials from the incoming props, to be applied by the
    /// next `create`. Called before `pool.get()` so a cold checkout opens with the
    /// freshest credentials a plugin stamped into `props`.
    pub fn set_current_credentials(&self, props: &Properties) {
        *self.current_credentials.lock().unwrap() = Credentials::from_props(props);
    }
}

impl<D: PooledDialect> Manager for WrapperManager<D> {
    type Type = D::Pooled;
    type Error = PluginError;

    async fn create(&self) -> Result<D::Pooled, PluginError> {
        // Clone the credentials out from under the lock so the lock is not held
        // across the raw connect, then overlay them onto the base props.
        let creds = self.current_credentials.lock().unwrap().clone();
        let props = creds.overlay(&self.base_props);
        // Open a raw connection via the dialect — non-recursion is inherent.
        self.dialect.create_pooled(&props).await
    }

    async fn recycle(
        &self,
        conn: &mut D::Pooled,
        _metrics: &Metrics,
    ) -> RecycleResult<PluginError> {
        // Delegate liveness check + session reset to the dialect; a failure means
        // deadpool discards the connection.
        D::recycle_pooled(conn).await.map_err(RecycleError::Backend)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_advanced_rust_driver_wrapper_core::PooledConn;
    use aws_advanced_rust_driver_wrapper_core::client_wrapper::ClientWrapper;
    use aws_advanced_rust_driver_wrapper_core::db_method::DBMethod;
    use aws_advanced_rust_driver_wrapper_core::driver_dialect::{
        CreatePooledFuture, CreateWrapperFuture, DatabaseFamily, DriverDialect, QueryExecutor,
        RecyclePooledFuture, SqlValue, WrapperInner,
    };
    use aws_advanced_rust_driver_wrapper_core::errors::plugin_error::DriverError;
    use aws_advanced_rust_driver_wrapper_core::host_info::HostSpec;
    use std::sync::Arc;

    // A pooled unit that records the password it was opened with, so tests can prove
    // `create` reads the current credentials rather than a construction snapshot.
    #[derive(Debug)]
    struct FakeUnit {
        opened_password: Option<String>,
        recycled: bool,
    }

    enum FakeWrapper {
        Pooled(Box<dyn PooledConn<FakeUnit>>),
    }

    impl std::fmt::Debug for FakeWrapper {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("FakeWrapper::Pooled")
        }
    }

    impl ClientWrapper for FakeWrapper {
        type Inner = FakeUnit;
        fn inner_mut(&mut self) -> &mut Self::Inner {
            match self {
                FakeWrapper::Pooled(guard) => guard.inner_mut(),
            }
        }
    }

    struct FakeExecutor;

    #[async_trait::async_trait]
    impl QueryExecutor for FakeExecutor {
        async fn check_exists(&mut self, _sql: &str) -> Result<bool, DriverError> {
            unreachable!()
        }
        async fn query_bool(&mut self, _sql: &str) -> Result<Option<bool>, DriverError> {
            unreachable!()
        }
        async fn query_int(&mut self, _sql: &str) -> Result<Option<i64>, DriverError> {
            unreachable!()
        }
        async fn query_string(&mut self, _sql: &str) -> Result<Option<String>, DriverError> {
            unreachable!()
        }
        async fn query_string_pair(
            &mut self,
            _sql: &str,
        ) -> Result<Option<(String, String)>, DriverError> {
            unreachable!()
        }
        async fn query_rows(&mut self, _sql: &str) -> Result<Vec<Vec<SqlValue>>, DriverError> {
            unreachable!()
        }
        async fn query_topology(
            &mut self,
            _sql: &str,
            _pattern: &str,
            _port: u16,
        ) -> Result<Vec<HostSpec>, DriverError> {
            unreachable!()
        }
    }

    // Fake dialect that records the password create_pooled observed, so tests can
    // prove create applies the current credentials.
    #[derive(Debug, Clone)]
    struct FakeDialect {
        last_opened_password: Arc<Mutex<Option<String>>>,
    }

    impl FakeDialect {
        fn new() -> Self {
            Self {
                last_opened_password: Arc::new(Mutex::new(None)),
            }
        }
    }

    impl DriverDialect for FakeDialect {
        type Wrapper = FakeWrapper;
        type Executor<'a> = FakeExecutor;

        fn database_family(&self) -> DatabaseFamily {
            DatabaseFamily::Postgres
        }
        fn create_client_wrapper(
            &self,
            _props: &Properties,
        ) -> CreateWrapperFuture<'_, Self::Wrapper> {
            unreachable!()
        }
        fn query_executor<'a>(&self, _wrapper: &'a mut Self::Wrapper) -> Self::Executor<'a> {
            FakeExecutor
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
        fn closing_sql_object_methods(&self) -> Vec<DBMethod> {
            Vec::new()
        }
    }

    impl PooledDialect for FakeDialect {
        type Pooled = FakeUnit;

        fn create_pooled<'a>(
            &'a self,
            props: &'a Properties,
        ) -> CreatePooledFuture<'a, Self::Pooled> {
            let observed = PASSWORD.get_string(props).map(str::to_string);
            let recorder = Arc::clone(&self.last_opened_password);
            Box::pin(async move {
                *recorder.lock().unwrap() = observed.clone();
                Ok(FakeUnit {
                    opened_password: observed,
                    recycled: false,
                })
            })
        }

        fn recycle_pooled(conn: &mut Self::Pooled) -> RecyclePooledFuture<'_> {
            // Mark the unit so the manager's recycle delegation is observable.
            Box::pin(async move {
                conn.recycled = true;
                Ok(())
            })
        }

        fn wrap_pooled(guard: Box<dyn PooledConn<WrapperInner<Self>>>) -> Self::Wrapper {
            FakeWrapper::Pooled(guard)
        }

        fn pooled_inner_mut(unit: &mut Self::Pooled) -> &mut WrapperInner<Self> {
            unit
        }
    }

    fn base_props(host: &str, user: &str, password: &str) -> Properties {
        let mut p = Properties::new();
        p.set("host", host);
        USER.set(&mut p, user);
        PASSWORD.set(&mut p, password);
        p
    }

    #[tokio::test]
    async fn create_opens_with_current_credentials() {
        let dialect = FakeDialect::new();
        let observed = Arc::clone(&dialect.last_opened_password);
        let manager = WrapperManager::new(dialect, base_props("db", "admin", "construction-time"));

        // Refresh credentials before create, mirroring connect's push before get().
        let mut fresh = Properties::new();
        PASSWORD.set(&mut fresh, "fresh-token");
        manager.set_current_credentials(&fresh);

        let unit = manager.create().await.unwrap();

        // create read the refreshed value, not the construction-time snapshot.
        assert_eq!(unit.opened_password.as_deref(), Some("fresh-token"));
        assert_eq!(observed.lock().unwrap().as_deref(), Some("fresh-token"));
    }

    #[tokio::test]
    async fn create_uses_base_credentials_before_refresh() {
        let dialect = FakeDialect::new();
        let manager = WrapperManager::new(dialect, base_props("db", "admin", "base-secret"));

        let unit = manager.create().await.unwrap();

        // Without a refresh, create applies the base props' credentials.
        assert_eq!(unit.opened_password.as_deref(), Some("base-secret"));
    }

    #[tokio::test]
    async fn set_current_credentials_updates_cell_read_by_create() {
        let dialect = FakeDialect::new();
        let manager = WrapperManager::new(dialect, base_props("db", "admin", "first"));

        let mut second = Properties::new();
        PASSWORD.set(&mut second, "second");
        manager.set_current_credentials(&second);

        let unit = manager.create().await.unwrap();
        assert_eq!(unit.opened_password.as_deref(), Some("second"));
    }

    #[tokio::test]
    async fn recycle_delegates_to_dialect() {
        let dialect = FakeDialect::new();
        let manager = WrapperManager::new(dialect, base_props("db", "admin", "p"));

        let mut unit = manager.create().await.unwrap();
        assert!(!unit.recycled);

        let metrics = Metrics::default();
        manager.recycle(&mut unit, &metrics).await.unwrap();
        assert!(unit.recycled);
    }

    // A dialect whose recycle reports failure, to prove the manager surfaces it as a
    // deadpool backend error (deadpool then discards the connection).
    #[derive(Debug, Clone)]
    struct FailingRecycleDialect;

    impl DriverDialect for FailingRecycleDialect {
        type Wrapper = FakeWrapper;
        type Executor<'a> = FakeExecutor;

        fn database_family(&self) -> DatabaseFamily {
            DatabaseFamily::Postgres
        }
        fn create_client_wrapper(
            &self,
            _props: &Properties,
        ) -> CreateWrapperFuture<'_, Self::Wrapper> {
            unreachable!()
        }
        fn query_executor<'a>(&self, _wrapper: &'a mut Self::Wrapper) -> Self::Executor<'a> {
            FakeExecutor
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
        fn closing_sql_object_methods(&self) -> Vec<DBMethod> {
            Vec::new()
        }
    }

    impl PooledDialect for FailingRecycleDialect {
        type Pooled = FakeUnit;

        fn create_pooled<'a>(
            &'a self,
            props: &'a Properties,
        ) -> CreatePooledFuture<'a, Self::Pooled> {
            let observed = PASSWORD.get_string(props).map(str::to_string);
            Box::pin(async move {
                Ok(FakeUnit {
                    opened_password: observed,
                    recycled: false,
                })
            })
        }

        fn recycle_pooled(_conn: &mut Self::Pooled) -> RecyclePooledFuture<'_> {
            Box::pin(async move { Err(PluginError::configuration("dead connection")) })
        }

        fn wrap_pooled(guard: Box<dyn PooledConn<WrapperInner<Self>>>) -> Self::Wrapper {
            FakeWrapper::Pooled(guard)
        }

        fn pooled_inner_mut(unit: &mut Self::Pooled) -> &mut WrapperInner<Self> {
            unit
        }
    }

    #[tokio::test]
    async fn recycle_failure_is_reported_as_backend_error() {
        let manager = WrapperManager::new(FailingRecycleDialect, base_props("db", "admin", "p"));
        let mut unit = manager.create().await.unwrap();

        let metrics = Metrics::default();
        let result = manager.recycle(&mut unit, &metrics).await;

        // A recycle failure must map to a deadpool backend error so the pool discards.
        match result {
            Err(RecycleError::Backend(PluginError::Configuration(msg))) => {
                assert_eq!(msg, "dead connection");
            }
            other => panic!("expected backend error, got {other:?}"),
        }
    }
}
