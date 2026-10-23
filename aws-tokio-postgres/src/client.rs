// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// Licensed under the Apache License, Version 2.0 (the "License").

use crate::connection_props::TokioPgConnectionStringParser;
use crate::dialect::TokioDriverDialect;
use crate::generic_client::AwsGenericClient;
use crate::query_executor::pg_plugin_error;
use crate::statement::{AwsStatement, ToAwsStatement, ToAwsStatementType};
use crate::transaction::AwsTransaction;
use async_trait::async_trait;
use aws_advanced_rust_driver_wrapper_core::App;
use aws_advanced_rust_driver_wrapper_core::PluginError;
use aws_advanced_rust_driver_wrapper_core::db_method::{self, DBMethod};
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, FullServiceContainer, TransactionState, run_execute, service_utility,
};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Row, SimpleQueryMessage};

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
    /// Open a connection using the shared `App` for cluster-scoped services,
    /// applying the default configuration (no named profile).
    pub async fn connect(
        conn_str: &str,
        tls: Tls,
        app: &App<TokioDriverDialect<Tls>>,
    ) -> Result<Self, PluginError> {
        Self::open(conn_str, tls, app, None).await
    }

    /// Open a connection using the shared `App`, applying the registered
    /// configuration profile `profile_name`. An unregistered profile name is a
    /// configuration error.
    pub async fn connect_with_profile(
        conn_str: &str,
        tls: Tls,
        app: &App<TokioDriverDialect<Tls>>,
        profile_name: &str,
    ) -> Result<Self, PluginError> {
        Self::open(conn_str, tls, app, Some(profile_name)).await
    }

    async fn open(
        conn_str: &str,
        tls: Tls,
        app: &App<TokioDriverDialect<Tls>>,
        profile_name: Option<&str>,
    ) -> Result<Self, PluginError> {
        let dialect = TokioDriverDialect::new(tls);
        let parser = TokioPgConnectionStringParser;
        let core_services = app.core_services();
        let configuration_profile = app.resolve_profile_for(profile_name, &parser, conn_str)?;

        let container = service_utility::create_standard_service_container(
            dialect,
            parser,
            conn_str,
            core_services,
            #[cfg(feature = "iam")]
            app.credentials_handler(),
            configuration_profile,
            app.connection_provider(),
        )
        .await?;
        Ok(AwsClient { container })
    }

    /// The service container backing this client (plugin manager + plugin
    /// service). Exposes wrapper state such as transaction tracking.
    pub fn container(
        &self,
    ) -> &FullServiceContainer<TokioDriverDialect<Tls>, TokioPgConnectionStringParser> {
        &self.container
    }

    pub async fn transaction(&mut self) -> Result<AwsTransaction<'_, Tls>, PluginError> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new(db_method::BEGIN, false, false, false, false),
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
            &DBMethod::new(db_method::EXECUTE_WITH, false, false, false, false),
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
        T: ?Sized + ToAwsStatement,
    {
        let sql_owned = statement.sql().map(str::to_owned);
        let mut ctx = self.container.pipeline_context();
        if let Some(sql) = &sql_owned {
            ctx = ctx.with_sql(sql);
        }
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new(db_method::EXECUTE, false, false, false, false),
            |mut w| async move {
                let r = match statement.to_aws_statement() {
                    ToAwsStatementType::Query(s) => w.inner_mut().execute(s, params).await,
                    ToAwsStatementType::Statement(s) => w.inner_mut().execute(s, params).await,
                }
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
        T: ?Sized + ToAwsStatement,
    {
        let sql_owned = statement.sql().map(str::to_owned);
        let mut ctx = self.container.pipeline_context();
        if let Some(sql) = &sql_owned {
            ctx = ctx.with_sql(sql);
        }
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new(db_method::QUERY, false, false, false, false),
            |mut w| async move {
                let r = match statement.to_aws_statement() {
                    ToAwsStatementType::Query(s) => w.inner_mut().query(s, params).await,
                    ToAwsStatementType::Statement(s) => w.inner_mut().query(s, params).await,
                }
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
        T: ?Sized + ToAwsStatement,
    {
        let sql_owned = statement.sql().map(str::to_owned);
        let mut ctx = self.container.pipeline_context();
        if let Some(sql) = &sql_owned {
            ctx = ctx.with_sql(sql);
        }
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new(db_method::QUERY_ONE, false, false, false, false),
            |mut w| async move {
                let r = match statement.to_aws_statement() {
                    ToAwsStatementType::Query(s) => w.inner_mut().query_one(s, params).await,
                    ToAwsStatementType::Statement(s) => w.inner_mut().query_one(s, params).await,
                }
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
        T: ?Sized + ToAwsStatement,
    {
        let sql_owned = statement.sql().map(str::to_owned);
        let mut ctx = self.container.pipeline_context();
        if let Some(sql) = &sql_owned {
            ctx = ctx.with_sql(sql);
        }
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new(db_method::QUERY_OPT, false, false, false, false),
            |mut w| async move {
                let r = match statement.to_aws_statement() {
                    ToAwsStatementType::Query(s) => w.inner_mut().query_opt(s, params).await,
                    ToAwsStatementType::Statement(s) => w.inner_mut().query_opt(s, params).await,
                }
                .map_err(pg_plugin_error);
                (w, r)
            },
        )
        .await
    }
    async fn prepare(&mut self, query: &str) -> Result<AwsStatement, PluginError> {
        let ctx = self.container.pipeline_context().with_sql(query);
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new(db_method::PREPARE, false, false, false, false),
            |mut w| async move {
                let r = w.inner_mut().prepare(query).await.map_err(pg_plugin_error);
                (w, r)
            },
        )
        .await
        .map(|stmt| AwsStatement::new(stmt, query))
    }
    async fn prepare_typed(
        &mut self,
        query: &str,
        parameter_types: &[Type],
    ) -> Result<AwsStatement, PluginError> {
        let ctx = self.container.pipeline_context().with_sql(query);
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new(db_method::PREPARE_TYPED, false, false, false, false),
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
        .map(|stmt| AwsStatement::new(stmt, query))
    }
    async fn batch_execute(&mut self, query: &str) -> Result<(), PluginError> {
        let ctx = self.container.pipeline_context().with_sql(query);
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new(db_method::BATCH_EXECUTE, false, false, false, false),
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
            &DBMethod::new(db_method::SIMPLE_QUERY, false, false, false, false),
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
