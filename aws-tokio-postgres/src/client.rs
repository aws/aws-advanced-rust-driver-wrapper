// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// Licensed under the Apache License, Version 2.0 (the "License").

use crate::connection_props::TokioPgConnectionStringParser;
use crate::dialect::TokioDriverDialect;
use crate::error::WrapError;
use crate::generic_client::AwsGenericClient;
use crate::transaction::AwsTransaction;
use async_trait::async_trait;
use aws_advanced_rust_driver_wrapper_core::db_method::DBMethod;
use aws_advanced_rust_driver_wrapper_core::plugins::connection_plugin::PluginError;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, FullServiceContainer, TransactionState, run_execute, service_utility,
};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Row, SimpleQueryMessage, Statement, ToStatement};

fn plugin_error_to_wrap(e: PluginError) -> WrapError {
    WrapError::from(e)
}

#[derive(Debug)]
pub struct AwsClient<Tls>
where
    Tls:
        tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    pub(crate) container:
        FullServiceContainer<TokioDriverDialect<Tls>, TokioPgConnectionStringParser>,
}

impl<Tls> AwsClient<Tls>
where
    Tls:
        tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    pub async fn connect(conn_str: &str, tls: Tls) -> Result<Self, WrapError> {
        let dialect = TokioDriverDialect::new(tls);
        let parser = TokioPgConnectionStringParser;
        let container =
            service_utility::create_standard_service_container(dialect, parser, conn_str, None)
                .await
                .map_err(WrapError::from)?;
        Ok(Self { container })
    }

    pub async fn transaction(&mut self) -> Result<AwsTransaction<'_, Tls>, WrapError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("begin", false, false, false, false),
            |mut w| async move {
                let r = w.inner_mut().batch_execute("BEGIN").await;
                if r.is_ok() {
                    w.set_transaction_state(TransactionState::Active);
                }
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r.map_err(WrapError::Driver))?;
        Ok(AwsTransaction::new(&self.container))
    }

    pub fn mark_transaction_unknown(&self) {
        self.container
            .plugin_service()
            .with_client_wrapper_mut(|w| {
                if w.transaction_state() == TransactionState::Active {
                    w.set_transaction_state(TransactionState::Unknown);
                }
            });
    }

    pub async fn execute_with<F, Fut, R>(&mut self, f: F) -> Result<R, PluginError>
    where
        F: FnOnce(&mut tokio_postgres::Client) -> Fut + Send,
        Fut: std::future::Future<Output = R> + Send,
        R: Send + 'static,
    {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("execute_with", false, false, false, false),
            |mut w| async move {
                let r = f(w.inner_mut()).await;
                (w, r)
            },
        )
        .await
    }
}

#[async_trait]
impl<Tls> AwsGenericClient for AwsClient<Tls>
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
                let r = w.inner_mut().execute(statement, params).await;
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r.map_err(WrapError::Driver))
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
                let r = w.inner_mut().query(statement, params).await;
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r.map_err(WrapError::Driver))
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
                let r = w.inner_mut().query_one(statement, params).await;
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r.map_err(WrapError::Driver))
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
                let r = w.inner_mut().query_opt(statement, params).await;
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r.map_err(WrapError::Driver))
    }
    async fn prepare(&mut self, query: &str) -> Result<Statement, WrapError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("prepare", false, false, false, false),
            |mut w| async move {
                let r = w.inner_mut().prepare(query).await;
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r.map_err(WrapError::Driver))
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
                let r = w.inner_mut().prepare_typed(query, parameter_types).await;
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r.map_err(WrapError::Driver))
    }
    async fn batch_execute(&mut self, query: &str) -> Result<(), WrapError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("batch_execute", false, false, false, false),
            |mut w| async move {
                let r = w.inner_mut().batch_execute(query).await;
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r.map_err(WrapError::Driver))
    }
    async fn simple_query(&mut self, query: &str) -> Result<Vec<SimpleQueryMessage>, WrapError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("simple_query", false, false, false, false),
            |mut w| async move {
                let r = w.inner_mut().simple_query(query).await;
                (w, r)
            },
        )
        .await
        .map_err(plugin_error_to_wrap)
        .and_then(|r| r.map_err(WrapError::Driver))
    }
}
