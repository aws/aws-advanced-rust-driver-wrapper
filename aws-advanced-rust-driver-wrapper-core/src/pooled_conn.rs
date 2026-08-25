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

//! Pool-neutral guard trait for a checked-out connection.
//!
//! `PooledConn<C>` is the neutral guard that a driver wrapper's pooled variant holds.
//! It exposes mutable access to the underlying connection `C` via `inner_mut()`.
//! Returning the connection to its pool on drop is provided by the concrete adapter,
//! which lives in a pool-library crate; this trait names no pool library.

/// Neutral guard over a checked-out connection of type `C`.
///
/// The pooled wrapper variant holds a `Box<dyn PooledConn<C>>` and reaches the
/// underlying connection through `inner_mut()`. The concrete adapter that implements
/// this trait supplies return-to-pool behavior in its own `Drop`.
pub trait PooledConn<C>: Send {
    /// Mutable reference to the checked-out connection.
    fn inner_mut(&mut self) -> &mut C;
}

#[cfg(test)]
mod tests {
    use super::PooledConn;
    use crate::client_wrapper::ClientWrapper;
    use crate::db_method::DBMethod;
    use crate::driver_dialect::{
        CreatePooledFuture, CreateWrapperFuture, DatabaseFamily, DriverDialect, PooledDialect,
        QueryExecutor, RecyclePooledFuture, SqlValue, WrapperInner,
    };
    use crate::errors::plugin_error::DriverError;
    use crate::host_info::HostSpec;
    use crate::properties::Properties;

    // Fake connection type the guard hands out.
    #[derive(Debug, Default)]
    struct FakeConn {
        touched: bool,
    }

    // Fake wrapper whose pooled role holds a neutral guard.
    enum FakeWrapper {
        Pooled(Box<dyn PooledConn<FakeConn>>),
    }

    impl std::fmt::Debug for FakeWrapper {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("FakeWrapper::Pooled")
        }
    }

    impl ClientWrapper for FakeWrapper {
        type Inner = FakeConn;

        fn inner_mut(&mut self) -> &mut Self::Inner {
            match self {
                FakeWrapper::Pooled(guard) => guard.inner_mut(),
            }
        }
    }

    // Fake guard: owns the connection and returns access through the neutral trait.
    struct FakeGuard {
        conn: FakeConn,
    }

    impl PooledConn<FakeConn> for FakeGuard {
        fn inner_mut(&mut self) -> &mut FakeConn {
            &mut self.conn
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

    #[derive(Debug)]
    struct FakeDialect;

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
            Box::pin(async {
                Ok(FakeWrapper::Pooled(Box::new(FakeGuard {
                    conn: FakeConn::default(),
                })))
            })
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
        type Pooled = FakeConn;

        fn create_pooled<'a>(
            &'a self,
            _props: &'a Properties,
        ) -> CreatePooledFuture<'a, Self::Pooled> {
            Box::pin(async { Ok(FakeConn::default()) })
        }

        fn recycle_pooled(conn: &mut Self::Pooled) -> RecyclePooledFuture<'_> {
            Box::pin(async move {
                conn.touched = true;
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

    #[tokio::test]
    async fn fake_dialect_implements_pooled_seam() {
        let dialect = FakeDialect;
        let props = Properties::new();

        // create_pooled yields a self-contained unit.
        let mut unit = dialect.create_pooled(&props).await.unwrap();
        assert!(!unit.touched);

        // recycle_pooled prepares the unit for reuse.
        FakeDialect::recycle_pooled(&mut unit).await.unwrap();
        assert!(unit.touched);
    }

    #[test]
    fn wrap_pooled_builds_wrapper_holding_neutral_guard() {
        // A boxed neutral guard can be wrapped into the dialect's wrapper.
        let guard: Box<dyn PooledConn<FakeConn>> = Box::new(FakeGuard {
            conn: FakeConn::default(),
        });
        let mut wrapper = FakeDialect::wrap_pooled(guard);

        // The wrapper reaches the underlying connection through the neutral guard.
        wrapper.inner_mut().touched = true;
        assert!(wrapper.inner_mut().touched);
    }

    #[test]
    fn guard_is_object_usable() {
        // The guard trait is object-safe and usable behind a Box.
        let mut guard: Box<dyn PooledConn<FakeConn>> = Box::new(FakeGuard {
            conn: FakeConn::default(),
        });
        assert!(!guard.inner_mut().touched);
    }
}
