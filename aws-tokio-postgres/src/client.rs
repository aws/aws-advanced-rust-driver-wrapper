// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// Licensed under the Apache License, Version 2.0 (the "License").

use crate::connection_props::TokioPgConnectionStringParser;
use crate::dialect::TokioDriverDialect;
use crate::generic_client::AwsGenericClient;
use crate::query_executor::pg_plugin_error;
use crate::transaction::AwsTransaction;
use crate::builder::AwsClientBuilder;
use async_trait::async_trait;
use aws_advanced_rust_driver_wrapper_core::App;
use aws_advanced_rust_driver_wrapper_core::PluginError;
use aws_advanced_rust_driver_wrapper_core::db_method::DBMethod;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, FullServiceContainer, TransactionState, run_execute, service_utility,
};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Row, SimpleQueryMessage, Statement, ToStatement};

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
    /// Open a connection using the shared [`App`] for cluster-scoped services.
    pub async fn connect(
        app: &App<TokioDriverDialect<Tls>>,
        conn_str: &str,
        tls: Tls,
    ) -> Result<Self, PluginError> {
        let dialect = TokioDriverDialect::new(tls);
        let parser = TokioPgConnectionStringParser;
        let core_services = app.core_services();
        let config = aws_advanced_rust_driver_wrapper_core::ConnectionConfig::default();
        let container = service_utility::create_standard_service_container(
            dialect,
            parser,
            conn_str,
            core_services,
            config,
        )
        .await?;
        Ok(Self { container })
    }

    /// Create a builder for configuring connection options before connecting.
    ///
    /// Use this when you need to set a custom credentials provider, configuration
    /// profile, or connection provider.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let client = AwsClient::builder("host=localhost user=postgres", NoTls)
    ///     .credentials_provider(my_handler)
    ///     .build()
    ///     .await?;
    /// ```
    pub fn builder(app: &App<TokioDriverDialect<Tls>>, conn_str: &str, tls: Tls) -> AwsClientBuilder<Tls> {
        AwsClientBuilder::new(conn_str, tls, app.core_services())
    }

    pub async fn transaction(&mut self) -> Result<AwsTransaction<'_, Tls>, PluginError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("begin", false, false, false, false),
            |mut w| async move {
                let r = w
                    .inner_mut()
                    .batch_execute("BEGIN")
                    .await
                    .map_err(pg_plugin_error);
                (w, r)
            },
        )
        .await?;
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
        Fut: std::future::Future<Output = Result<R, PluginError>> + Send,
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
    ) -> Result<u64, PluginError>
    where
        T: ?Sized + ToStatement + Sync + Send,
    {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("execute", false, false, false, false),
            |mut w| async move {
                let r = w
                    .inner_mut()
                    .execute(statement, params)
                    .await
                    .map_err(pg_plugin_error);
                (w, r)
            },
        )
        .await
    }
    async fn query<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>, PluginError>
    where
        T: ?Sized + ToStatement + Sync + Send,
    {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("query", false, false, false, false),
            |mut w| async move {
                let r = w
                    .inner_mut()
                    .query(statement, params)
                    .await
                    .map_err(pg_plugin_error);
                (w, r)
            },
        )
        .await
    }
    async fn query_one<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Row, PluginError>
    where
        T: ?Sized + ToStatement + Sync + Send,
    {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("query_one", false, false, false, false),
            |mut w| async move {
                let r = w
                    .inner_mut()
                    .query_one(statement, params)
                    .await
                    .map_err(pg_plugin_error);
                (w, r)
            },
        )
        .await
    }
    async fn query_opt<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, PluginError>
    where
        T: ?Sized + ToStatement + Sync + Send,
    {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("query_opt", false, false, false, false),
            |mut w| async move {
                let r = w
                    .inner_mut()
                    .query_opt(statement, params)
                    .await
                    .map_err(pg_plugin_error);
                (w, r)
            },
        )
        .await
    }
    async fn prepare(&mut self, query: &str) -> Result<Statement, PluginError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("prepare", false, false, false, false),
            |mut w| async move {
                let r = w.inner_mut().prepare(query).await.map_err(pg_plugin_error);
                (w, r)
            },
        )
        .await
    }
    async fn prepare_typed(
        &mut self,
        query: &str,
        parameter_types: &[Type],
    ) -> Result<Statement, PluginError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("prepare_typed", false, false, false, false),
            |mut w| async move {
                let r = w
                    .inner_mut()
                    .prepare_typed(query, parameter_types)
                    .await
                    .map_err(pg_plugin_error);
                (w, r)
            },
        )
        .await
    }
    async fn batch_execute(&mut self, query: &str) -> Result<(), PluginError> {
        let ctx = self.container.pipeline_context().with_sql(query);
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("batch_execute", false, false, false, false),
            |mut w| async move {
                let r = w
                    .inner_mut()
                    .batch_execute(query)
                    .await
                    .map_err(pg_plugin_error);
                (w, r)
            },
        )
        .await
    }
    async fn simple_query(&mut self, query: &str) -> Result<Vec<SimpleQueryMessage>, PluginError> {
        let ctx = self.container.pipeline_context().with_sql(query);
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new("simple_query", false, false, false, false),
            |mut w| async move {
                let r = w
                    .inner_mut()
                    .simple_query(query)
                    .await
                    .map_err(pg_plugin_error);
                (w, r)
            },
        )
        .await
    }
}
