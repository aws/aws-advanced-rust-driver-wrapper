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

//! Transaction guard for aws-tokio-postgres.
//!
//! Uses run_execute from plugin_manager for pipeline execution.

use crate::connection_props::TokioPgConnectionStringParser;
use crate::dialect::TokioDriverDialect;
use crate::error::WrapError;
use crate::generic_client::AwsGenericClient;
use async_trait::async_trait;
use aws_advanced_rust_driver_wrapper_core::db_method::DBMethod;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, FullServiceContainer, TransactionState, run_execute,
};
use std::marker::PhantomData;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Row, SimpleQueryMessage, Socket, Statement, ToStatement};

fn plugin_error_to_wrap(e: aws_advanced_rust_driver_wrapper_core::PluginError) -> WrapError {
    WrapError::from(e)
}

fn ensure_transaction_usable(state: TransactionState) -> Result<(), WrapError> {
    match state {
        TransactionState::Active => Ok(()),
        TransactionState::Unknown => Err(WrapError::Failover(
            aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError::TransactionStateUnknown {
                cause: "transaction state unknown due to failover/disconnect".into(),
                new_host: String::new(),
            },
        )),
        TransactionState::None => Ok(()),
    }
}

/// Transaction guard. All queries and commit/rollback go through the service container.
#[derive(Debug)]
pub struct AwsTransaction<'a, Tls>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<Socket>>::Future: Send,
{
    pub(crate) container:
        &'a FullServiceContainer<TokioDriverDialect<Tls>, TokioPgConnectionStringParser>,
    _tls: PhantomData<Tls>,
}

impl<'a, Tls> AwsTransaction<'a, Tls>
where
    Tls:
        tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    pub(crate) fn new(
        container: &'a FullServiceContainer<TokioDriverDialect<Tls>, TokioPgConnectionStringParser>,
    ) -> Self {
        Self {
            container,
            _tls: PhantomData,
        }
    }

    pub async fn commit(self) -> Result<(), WrapError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("commit", false, false, false, false),
            |mut w| async move {
                let state = w.transaction_state();
                if state == TransactionState::Unknown {
                    return (w, Err(WrapError::Failover(
                        aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError::TransactionStateUnknown {
                            cause: "transaction state unknown due to failover/disconnect".into(),
                            new_host: String::new(),
                        },
                    )));
                }
                if state != TransactionState::Active {
                    return (w, Ok(()));
                }
                let r = w.inner_mut().batch_execute("COMMIT").await.map_err(WrapError::Driver);
                if r.is_ok() {
                    w.set_transaction_state(TransactionState::None);
                }
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r)
    }

    pub async fn rollback(self) -> Result<(), WrapError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("rollback", false, false, false, false),
            |mut w| async move {
                let state = w.transaction_state();
                if state == TransactionState::Unknown {
                    return (w, Err(WrapError::Failover(
                        aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError::TransactionStateUnknown {
                            cause: "transaction state unknown due to failover/disconnect".into(),
                            new_host: String::new(),
                        },
                    )));
                }
                if state != TransactionState::Active {
                    return (w, Ok(()));
                }
                let r = w.inner_mut().batch_execute("ROLLBACK").await.map_err(WrapError::Driver);
                if r.is_ok() {
                    w.set_transaction_state(TransactionState::None);
                }
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r)
    }
}

#[async_trait]
impl<'a, Tls> AwsGenericClient for AwsTransaction<'a, Tls>
where
    Tls:
        tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    async fn execute<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<u64, WrapError>
    where
        T: ?Sized + ToStatement + Sync + Send,
    {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("execute", false, false, false, false),
            |mut w| async move {
                if let Err(e) = ensure_transaction_usable(w.transaction_state()) {
                    return (w, Err(e));
                }
                if w.transaction_state() != TransactionState::Active {
                    return (w, Err(WrapError::TransactionNotActive));
                }
                let r = w
                    .inner_mut()
                    .execute(statement, params)
                    .await
                    .map_err(WrapError::Driver);
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r)
    }

    async fn query<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>, WrapError>
    where
        T: ?Sized + ToStatement + Sync + Send,
    {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("query", false, false, false, false),
            |mut w| async move {
                if let Err(e) = ensure_transaction_usable(w.transaction_state()) {
                    return (w, Err(e));
                }
                if w.transaction_state() != TransactionState::Active {
                    return (w, Err(WrapError::TransactionNotActive));
                }
                let r = w
                    .inner_mut()
                    .query(statement, params)
                    .await
                    .map_err(WrapError::Driver);
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r)
    }

    async fn query_one<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Row, WrapError>
    where
        T: ?Sized + ToStatement + Sync + Send,
    {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("query_one", false, false, false, false),
            |mut w| async move {
                if let Err(e) = ensure_transaction_usable(w.transaction_state()) {
                    return (w, Err(e));
                }
                if w.transaction_state() != TransactionState::Active {
                    return (w, Err(WrapError::TransactionNotActive));
                }
                let r = w
                    .inner_mut()
                    .query_one(statement, params)
                    .await
                    .map_err(WrapError::Driver);
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r)
    }

    async fn query_opt<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, WrapError>
    where
        T: ?Sized + ToStatement + Sync + Send,
    {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("query_opt", false, false, false, false),
            |mut w| async move {
                if let Err(e) = ensure_transaction_usable(w.transaction_state()) {
                    return (w, Err(e));
                }
                if w.transaction_state() != TransactionState::Active {
                    return (w, Err(WrapError::TransactionNotActive));
                }
                let r = w
                    .inner_mut()
                    .query_opt(statement, params)
                    .await
                    .map_err(WrapError::Driver);
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r)
    }

    async fn prepare(&mut self, query: &str) -> Result<Statement, WrapError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("prepare", false, false, false, false),
            |mut w| async move {
                if let Err(e) = ensure_transaction_usable(w.transaction_state()) {
                    return (w, Err(e));
                }
                if w.transaction_state() != TransactionState::Active {
                    return (w, Err(WrapError::TransactionNotActive));
                }
                let r = w
                    .inner_mut()
                    .prepare(query)
                    .await
                    .map_err(WrapError::Driver);
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r)
    }

    async fn prepare_typed(
        &mut self,
        query: &str,
        parameter_types: &[Type],
    ) -> Result<Statement, WrapError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("prepare_typed", false, false, false, false),
            |mut w| async move {
                if let Err(e) = ensure_transaction_usable(w.transaction_state()) {
                    return (w, Err(e));
                }
                if w.transaction_state() != TransactionState::Active {
                    return (w, Err(WrapError::TransactionNotActive));
                }
                let r = w
                    .inner_mut()
                    .prepare_typed(query, parameter_types)
                    .await
                    .map_err(WrapError::Driver);
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r)
    }

    async fn batch_execute(&mut self, query: &str) -> Result<(), WrapError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("batch_execute", false, false, false, false),
            |mut w| async move {
                if let Err(e) = ensure_transaction_usable(w.transaction_state()) {
                    return (w, Err(e));
                }
                if w.transaction_state() != TransactionState::Active {
                    return (w, Err(WrapError::TransactionNotActive));
                }
                let r = w
                    .inner_mut()
                    .batch_execute(query)
                    .await
                    .map_err(WrapError::Driver);
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r)
    }

    async fn simple_query(&mut self, query: &str) -> Result<Vec<SimpleQueryMessage>, WrapError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("simple_query", false, false, false, false),
            |mut w| async move {
                if let Err(e) = ensure_transaction_usable(w.transaction_state()) {
                    return (w, Err(e));
                }
                if w.transaction_state() != TransactionState::Active {
                    return (w, Err(WrapError::TransactionNotActive));
                }
                let r = w
                    .inner_mut()
                    .simple_query(query)
                    .await
                    .map_err(WrapError::Driver);
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r)
    }
}

impl<'a, Tls> Drop for AwsTransaction<'a, Tls>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<Socket>>::Future: Send,
{
    fn drop(&mut self) {
        self.container
            .plugin_service()
            .with_client_wrapper_mut(|w| {
                if w.transaction_state() == TransactionState::Active {
                    w.set_transaction_state(TransactionState::None);
                }
            });
    }
}
