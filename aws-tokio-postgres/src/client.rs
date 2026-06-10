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

//! AWS-wrapped tokio-postgres client.
//!
//! `AwsClient` only calls the open pipeline; the dialect's `create_client_wrapper`
//! opens the underlying connection during wrapper construction.

use async_trait::async_trait;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, FullServiceContainer, TransactionState,
    service_utility,
};
use std::sync::Arc;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Row, SimpleQueryMessage, Statement, ToStatement};
use aws_advanced_rust_driver_wrapper_core::PluginError;
use crate::connection_props::TokioPgConnectionStringParser;
use crate::dialect::TokioDriverDialect;
use crate::error::WrapError;
use crate::generic_client::AwsGenericClient;
use crate::transaction::AwsTransaction;

fn plugin_error_to_wrap(e: PluginError) -> WrapError {
    WrapError::from(e)
}

/// AWS-wrapped tokio-postgres client. Use with `connect(conn_str, tls)`.
/// Owns a FullServiceContainer that holds the plugin manager and plugin service.
#[derive(Debug)]
pub struct AwsClient<Tls>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    pub(crate) container: FullServiceContainer<TokioDriverDialect<Tls>>,
}

impl<Tls> AwsClient<Tls>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    /// Connect using a libpq-style connection string and the given TLS connector.
    pub async fn connect(conn_str: &str, tls: Tls) -> Result<Self, WrapError> {
        log::debug!("[AwsClient] connect() called with conn_str={}", conn_str);
        let dialect = TokioDriverDialect::new(tls);
        let parser = Arc::new(TokioPgConnectionStringParser) as Arc<dyn aws_advanced_rust_driver_wrapper_core::ConnectionStringParser>;
        let (storage, monitor, events, conn_provider) =
            aws_advanced_rust_driver_wrapper_core::default_services::default_global_services();
        let config = aws_advanced_rust_driver_wrapper_core::ServiceContainerConfig {
            storage_service: storage,
            monitor_service: monitor,
            event_publisher: events,
            default_connection_provider: conn_provider,
            configuration_profile: None,
        };
        let container = service_utility::create_standard_service_container(
                Arc::new(dialect),
                parser,
                conn_str,
                config,
            )
            .await
            .map_err(WrapError::Plugin)?;
        log::debug!("[AwsClient] connect() completed successfully");
        Ok(Self { container })
    }

    /// Begin a transaction. Same API as `tokio_postgres::Client::transaction`.
    pub async fn transaction(&mut self) -> Result<AwsTransaction<'_, Tls>, WrapError> {
        log::debug!("[AwsClient] transaction() called");
        let result = self.container
            .execute("begin", |mut w| async move {
                let r = w.inner_mut().batch_execute("BEGIN").await;
                if r.is_ok() {
                    w.set_transaction_state(TransactionState::Active);
                }
                (w, r)
            })
            .await
            .map_err(plugin_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver));
        match &result {
            Ok(_) => log::debug!("[AwsClient] transaction() completed successfully"),
            Err(e) => log::debug!("[AwsClient] transaction() failed: {}", e),
        }
        result?;
        Ok(AwsTransaction::new(&self.container))
    }

    /// Mark the current transaction state as unknown (e.g. failover during tx).
    pub fn mark_transaction_unknown(&self) {
        self.container.plugin_service().with_client_wrapper_mut(|w| {
            if w.transaction_state() == TransactionState::Active {
                w.set_transaction_state(TransactionState::Unknown);
            }
        });
    }

    /// Execute a closure with the inner tokio_postgres::Client (for plugin/advanced use).
    pub async fn execute_with<F, Fut, R>(&mut self, f: F) -> Result<R, PluginError>
    where
        F: FnOnce(&mut tokio_postgres::Client) -> Fut + Send,
        Fut: std::future::Future<Output = R> + Send,
        R: Send + 'static,
    {
        self.container.execute("execute_with", |mut w| async move {
            let r = f(w.inner_mut()).await;
            (w, r)
        }).await
    }
}

#[async_trait]
impl<Tls> AwsGenericClient for AwsClient<Tls>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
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
        log::debug!("[AwsClient] execute() called");
        let result = self.container
            .execute("execute", |mut w| async move {
                let r = w.inner_mut().execute(statement, params).await;
                (w, r)
            })
            .await
            .map_err(plugin_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver));
        log::debug!("[AwsClient] execute() completed");
        result
    }

    async fn query<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>, WrapError>
    where
        T: ?Sized + ToStatement + Sync + Send,
    {
        log::debug!("[AwsClient] query() called");
        let result = self.container
            .execute("query", |mut w| async move {
                let r = w.inner_mut().query(statement, params).await;
                (w, r)
            })
            .await
            .map_err(plugin_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver));
        log::debug!("[AwsClient] query() completed");
        result
    }

    async fn query_one<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Row, WrapError>
    where
        T: ?Sized + ToStatement + Sync + Send,
    {
        log::debug!("[AwsClient] query_one() called");
        let result = self.container
            .execute("query_one", |mut w| async move {
                let r = w.inner_mut().query_one(statement, params).await;
                (w, r)
            })
            .await
            .map_err(plugin_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver));
        log::debug!("[AwsClient] query_one() completed");
        result
    }

    async fn query_opt<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, WrapError>
    where
        T: ?Sized + ToStatement + Sync + Send,
    {
        self.container
            .execute("query_opt", |mut w| async move {
                let r = w.inner_mut().query_opt(statement, params).await;
                (w, r)
            })
            .await
            .map_err(plugin_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver))
    }

    async fn prepare(&mut self, query: &str) -> Result<Statement, WrapError> {
        self.container
            .execute("prepare", |mut w| async move {
                let r = w.inner_mut().prepare(query).await;
                (w, r)
            })
            .await
            .map_err(plugin_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver))
    }

    async fn prepare_typed(
        &mut self,
        query: &str,
        parameter_types: &[Type],
    ) -> Result<Statement, WrapError> {
        self.container
            .execute("prepare_typed", |mut w| async move {
                let r = w.inner_mut().prepare_typed(query, parameter_types).await;
                (w, r)
            })
            .await
            .map_err(plugin_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver))
    }

    async fn batch_execute(&mut self, query: &str) -> Result<(), WrapError> {
        self.container
            .execute("batch_execute", |mut w| async move {
                let r = w.inner_mut().batch_execute(query).await;
                (w, r)
            })
            .await
            .map_err(plugin_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver))
    }

    async fn simple_query(
        &mut self,
        query: &str,
    ) -> Result<Vec<SimpleQueryMessage>, WrapError> {
        self.container
            .execute("simple_query", |mut w| async move {
                let r = w.inner_mut().simple_query(query).await;
                (w, r)
            })
            .await
            .map_err(plugin_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver))
    }
}
