// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// Licensed under the Apache License, Version 2.0 (the "License").

use crate::bound_params::bind_params;
use crate::connection_props::TokioPgConnectionStringParser;
use crate::dialect::TokioDriverDialect;
use crate::generic_client::AwsGenericClient;
use crate::query_executor::pg_wrapper_error;
use crate::row::{EncryptionHandle, Row};
use crate::statement::{
    AwsStatement, ToAwsStatement, ToAwsStatementType, effective_execute_sql, effective_prepare_sql,
    prepared_handle, prepared_statement, seed_prepared_analysis,
};
use crate::transaction::AwsTransaction;
use crate::transaction_builder::AwsTransactionBuilder;
use async_trait::async_trait;
use aws_advanced_rust_driver_wrapper_core::App;
use aws_advanced_rust_driver_wrapper_core::Error;
use aws_advanced_rust_driver_wrapper_core::db_method::{self, DBMethod};
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, FullServiceContainer, TransactionState, create_standard_service_container,
    run_execute,
};
use std::future::Future;
use std::pin::Pin;
use tokio_postgres::SimpleQueryMessage;
use tokio_postgres::types::{ToSql, Type};

/// The future an [`AwsClient::execute_with`] closure returns. It may borrow the
/// driver client for `'c`, so it can await calls on it.
pub type ExecuteWithFuture<'c, R> = Pin<Box<dyn Future<Output = Result<R, Error>> + Send + 'c>>;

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
    ) -> Result<Self, Error> {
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
    ) -> Result<Self, Error> {
        Self::open(conn_str, tls, app, Some(profile_name)).await
    }

    async fn open(
        conn_str: &str,
        tls: Tls,
        app: &App<TokioDriverDialect<Tls>>,
        profile_name: Option<&str>,
    ) -> Result<Self, Error> {
        let dialect = TokioDriverDialect::new(tls);
        let parser = TokioPgConnectionStringParser;
        let configuration_profile = app.resolve_profile_for(profile_name, &parser, conn_str)?;

        let container = create_standard_service_container(
            dialect,
            parser,
            conn_str,
            app,
            configuration_profile,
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

    /// Reloads this connection's encryption metadata now.
    ///
    /// Call after provisioning, rotating, or removing a column's encryption so
    /// this connection uses the new configuration immediately. Other connections
    /// pick it up on their next background refresh. A no-op when the KMS
    /// encryption plugin is not enabled on this connection.
    #[cfg(feature = "kms")]
    pub async fn refresh_encryption_metadata(&self) -> Result<(), Error> {
        match self.container.encryption() {
            Some(services) => services.refresh_metadata().await,
            None => Ok(()),
        }
    }

    /// Whether a transaction may be open on this client. True when the wrapper
    /// tracks one as active, when its outcome is unknown after a failover, or
    /// when the state cannot be read (a cancelled query dropped the underlying
    /// connection).
    ///
    /// Raw-SQL tracking only inspects the first statement of each call, so a
    /// transaction opened by a later statement in a multi-statement string is
    /// not seen.
    pub fn in_transaction(&self) -> bool {
        self.container
            .plugin_service()
            .with_client_wrapper_mut(|w| w.transaction_state() != TransactionState::None)
            .unwrap_or(true)
    }

    pub async fn transaction(&mut self) -> Result<AwsTransaction<'_, Tls>, Error> {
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
                    .map_err(pg_wrapper_error);
                (w, r)
            },
        )
        .await?;
        Ok(AwsTransaction::new(&self.container))
    }

    /// Returns a builder for a transaction with an isolation level, access mode,
    /// or deferrability.
    ///
    /// ```no_run
    /// # use aws_tokio_postgres::{AwsClient, IsolationLevel, NoTls, Error};
    /// # async fn example(client: &mut AwsClient<NoTls>) -> Result<(), Error> {
    /// let tx = client
    ///     .build_transaction()
    ///     .isolation_level(IsolationLevel::Serializable)
    ///     .read_only(true)
    ///     .start()
    ///     .await?;
    /// tx.commit().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn build_transaction(&mut self) -> AwsTransactionBuilder<'_, Tls> {
        AwsTransactionBuilder::new(self)
    }

    /// Checks that the connection is still usable with a minimal round trip.
    ///
    /// Routed through the plugin chain like any other call, so a probe that
    /// fails on a broken connection lets failover replace it instead of only
    /// reporting the failure.
    pub async fn check_connection(&mut self) -> Result<(), Error> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new(db_method::CONNECTION_PING, false, false, false, false),
            |mut w| async move {
                let r = w
                    .inner_mut()
                    .check_connection()
                    .await
                    .map_err(pg_wrapper_error);
                (w, r)
            },
        )
        .await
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

    /// Runs a closure against the raw `tokio_postgres::Client` inside the plugin
    /// pipeline.
    ///
    /// Plugins cover the closure only while it runs. Failover sees a network
    /// error raised inside it; once it returns, they no longer see anything.
    ///
    /// # Finish all network work inside the closure
    ///
    /// Several driver types keep reading from or writing to the connection
    /// after the call that created them returns: [`RowStream`] (from
    /// `query_raw` and `query_typed_raw`), [`SimpleQueryStream`] (from
    /// `simple_query_raw`), [`CopyOutStream`] (from `copy_out`) and
    /// [`CopyInSink`] (from `copy_in`). They carry no lifetime, so the compiler
    /// lets the closure return one. Do not: read each stream to the end, and
    /// `finish` each sink, before the closure returns.
    ///
    /// A stream or sink that escapes the closure causes these problems:
    ///
    /// - A network error while it is polled reaches the caller as a raw driver
    ///   error, and failover does not run.
    /// - While it is held but not polled, the connection stops delivering
    ///   replies, so every later call on this client waits behind it. A later
    ///   call awaited on the same task never completes.
    /// - An unfinished `CopyInSink` leaves the session in COPY mode, where the
    ///   server rejects ordinary statements.
    /// - If a failover replaces the connection, a stream still attached to the
    ///   old one can finish reading from it, possibly from a demoted writer.
    ///
    /// The closure returns a boxed future so it can borrow the client:
    ///
    /// ```no_run
    /// # use aws_tokio_postgres::{AwsClient, NoTls, Error};
    /// # async fn example(client: &mut AwsClient<NoTls>) -> Result<(), Error> {
    /// use futures_util::TryStreamExt;
    ///
    /// let count = client
    ///     .execute_with(|c| {
    ///         Box::pin(async move {
    ///             let stream = c
    ///                 .query_raw("SELECT generate_series(1, 1000)", std::iter::empty::<i32>())
    ///                 .await
    ///                 .map_err(|e| Error::configuration(e.to_string()))?;
    ///             // Drained here, inside the pipeline.
    ///             let rows: Vec<_> = stream
    ///                 .try_collect()
    ///                 .await
    ///                 .map_err(|e| Error::configuration(e.to_string()))?;
    ///             Ok(rows.len())
    ///         })
    ///     })
    ///     .await?;
    /// # let _ = count;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # What the plugins do not see
    ///
    /// The call carries no SQL, so plugins and transaction tracking cannot
    /// inspect what the closure runs:
    ///
    /// - A `BEGIN`, `COMMIT`, `ROLLBACK` or `SET` issued inside it is not
    ///   tracked. Use [`transaction`](Self::transaction),
    ///   [`build_transaction`](Self::build_transaction) and the
    ///   [`AwsGenericClient`] methods for statements that change transaction or
    ///   session state.
    /// - Column encryption does not apply: writes through it are not encrypted
    ///   and reads are not decrypted. Do not use it on an encrypted table
    ///   expecting the encryption plugin to act.
    ///
    /// [`RowStream`]: tokio_postgres::RowStream
    /// [`SimpleQueryStream`]: tokio_postgres::SimpleQueryStream
    /// [`CopyOutStream`]: tokio_postgres::CopyOutStream
    /// [`CopyInSink`]: tokio_postgres::CopyInSink
    pub async fn execute_with<F, R>(&mut self, f: F) -> Result<R, Error>
    where
        F: for<'c> FnOnce(&'c mut tokio_postgres::Client) -> ExecuteWithFuture<'c, R> + Send,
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
    ) -> Result<u64, Error>
    where
        T: ?Sized + ToAwsStatement,
    {
        let sql_owned = statement.sql().map(str::to_owned);
        let mut ctx = self.container.pipeline_context();
        if let Some(sql) = &sql_owned {
            ctx = ctx.with_sql(sql);
        }
        // Give the encryption plugin a probe over this call's parameters. The
        // encoder borrows `params`, which outlive the pipeline call.
        #[cfg(feature = "kms")]
        let encoder = crate::encode_probe::TokioParamEncoder::new(params);
        #[cfg(feature = "kms")]
        {
            ctx = ctx.with_param_encoder(Some(&encoder));
        }
        // A statement prepared through the wrapper already knows its mapping.
        seed_prepared_analysis(&ctx, statement);
        let ctx_ref = &ctx;
        run_execute(
            self.container.plugins(),
            ctx_ref,
            &DBMethod::new(db_method::EXECUTE, false, false, false, false),
            move |mut w| async move {
                let analysis = ctx_ref.sql_context();
                let bound = bind_params(ctx_ref, params);
                let r = match statement.to_aws_statement() {
                    // Unprepared: send the rewritten SQL when a plugin set one.
                    ToAwsStatementType::Query(s) => {
                        let effective = effective_execute_sql(&analysis, s);
                        w.inner_mut().execute(effective, &bound.as_refs()).await
                    }
                    // Prepared: the SQL was fixed at prepare; only bind parameters. If the
                    // connection changed since, the statement is prepared again on it first.
                    ToAwsStatementType::Statement(s) => {
                        match prepared_handle(statement, s, &mut w).await {
                            Ok(s) => w.inner_mut().execute(&s, &bound.as_refs()).await,
                            Err(e) => Err(e),
                        }
                    }
                }
                .map_err(pg_wrapper_error);
                (w, r)
            },
        )
        .await
    }

    async fn query<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>, Error>
    where
        T: ?Sized + ToAwsStatement,
    {
        let sql_owned = statement.sql().map(str::to_owned);
        let mut ctx = self.container.pipeline_context();
        if let Some(sql) = &sql_owned {
            ctx = ctx.with_sql(sql);
        }
        // Give the encryption plugin a probe over this call's parameters. The
        // encoder borrows `params`, which outlive the pipeline call.
        #[cfg(feature = "kms")]
        let encoder = crate::encode_probe::TokioParamEncoder::new(params);
        #[cfg(feature = "kms")]
        {
            ctx = ctx.with_param_encoder(Some(&encoder));
        }
        // A statement prepared through the wrapper already knows its mapping.
        seed_prepared_analysis(&ctx, statement);
        let ctx_ref = &ctx;
        let rows = run_execute(
            self.container.plugins(),
            ctx_ref,
            &DBMethod::new(db_method::QUERY, false, false, false, false),
            move |mut w| async move {
                let analysis = ctx_ref.sql_context();
                let bound = bind_params(ctx_ref, params);
                let r = match statement.to_aws_statement() {
                    // Unprepared: send the rewritten SQL when a plugin set one.
                    ToAwsStatementType::Query(s) => {
                        let effective = effective_execute_sql(&analysis, s);
                        w.inner_mut().query(effective, &bound.as_refs()).await
                    }
                    // Prepared: the SQL was fixed at prepare; only bind parameters. If the
                    // connection changed since, the statement is prepared again on it first.
                    ToAwsStatementType::Statement(s) => {
                        match prepared_handle(statement, s, &mut w).await {
                            Ok(s) => w.inner_mut().query(&s, &bound.as_refs()).await,
                            Err(e) => Err(e),
                        }
                    }
                }
                .map_err(pg_wrapper_error);
                (w, r)
            },
        )
        .await?;
        let handle = EncryptionHandle::from_container(&self.container);
        handle.wrap_rows(rows).await
    }

    async fn query_one<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Row, Error>
    where
        T: ?Sized + ToAwsStatement,
    {
        let sql_owned = statement.sql().map(str::to_owned);
        let mut ctx = self.container.pipeline_context();
        if let Some(sql) = &sql_owned {
            ctx = ctx.with_sql(sql);
        }
        // Give the encryption plugin a probe over this call's parameters. The
        // encoder borrows `params`, which outlive the pipeline call.
        #[cfg(feature = "kms")]
        let encoder = crate::encode_probe::TokioParamEncoder::new(params);
        #[cfg(feature = "kms")]
        {
            ctx = ctx.with_param_encoder(Some(&encoder));
        }
        // A statement prepared through the wrapper already knows its mapping.
        seed_prepared_analysis(&ctx, statement);
        let ctx_ref = &ctx;
        let row = run_execute(
            self.container.plugins(),
            ctx_ref,
            &DBMethod::new(db_method::QUERY_ONE, false, false, false, false),
            move |mut w| async move {
                let analysis = ctx_ref.sql_context();
                let bound = bind_params(ctx_ref, params);
                let r = match statement.to_aws_statement() {
                    // Unprepared: send the rewritten SQL when a plugin set one.
                    ToAwsStatementType::Query(s) => {
                        let effective = effective_execute_sql(&analysis, s);
                        w.inner_mut().query_one(effective, &bound.as_refs()).await
                    }
                    // Prepared: the SQL was fixed at prepare; only bind parameters. If the
                    // connection changed since, the statement is prepared again on it first.
                    ToAwsStatementType::Statement(s) => {
                        match prepared_handle(statement, s, &mut w).await {
                            Ok(s) => w.inner_mut().query_one(&s, &bound.as_refs()).await,
                            Err(e) => Err(e),
                        }
                    }
                }
                .map_err(pg_wrapper_error);
                (w, r)
            },
        )
        .await?;
        let handle = EncryptionHandle::from_container(&self.container);
        Ok(handle
            .wrap_rows(vec![row])
            .await?
            .pop()
            .expect("one row wraps to one row"))
    }

    async fn query_opt<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, Error>
    where
        T: ?Sized + ToAwsStatement,
    {
        let sql_owned = statement.sql().map(str::to_owned);
        let mut ctx = self.container.pipeline_context();
        if let Some(sql) = &sql_owned {
            ctx = ctx.with_sql(sql);
        }
        // Give the encryption plugin a probe over this call's parameters. The
        // encoder borrows `params`, which outlive the pipeline call.
        #[cfg(feature = "kms")]
        let encoder = crate::encode_probe::TokioParamEncoder::new(params);
        #[cfg(feature = "kms")]
        {
            ctx = ctx.with_param_encoder(Some(&encoder));
        }
        // A statement prepared through the wrapper already knows its mapping.
        seed_prepared_analysis(&ctx, statement);
        let ctx_ref = &ctx;
        let row = run_execute(
            self.container.plugins(),
            ctx_ref,
            &DBMethod::new(db_method::QUERY_OPT, false, false, false, false),
            move |mut w| async move {
                let analysis = ctx_ref.sql_context();
                let bound = bind_params(ctx_ref, params);
                let r = match statement.to_aws_statement() {
                    // Unprepared: send the rewritten SQL when a plugin set one.
                    ToAwsStatementType::Query(s) => {
                        let effective = effective_execute_sql(&analysis, s);
                        w.inner_mut().query_opt(effective, &bound.as_refs()).await
                    }
                    // Prepared: the SQL was fixed at prepare; only bind parameters. If the
                    // connection changed since, the statement is prepared again on it first.
                    ToAwsStatementType::Statement(s) => {
                        match prepared_handle(statement, s, &mut w).await {
                            Ok(s) => w.inner_mut().query_opt(&s, &bound.as_refs()).await,
                            Err(e) => Err(e),
                        }
                    }
                }
                .map_err(pg_wrapper_error);
                (w, r)
            },
        )
        .await?;
        let handle = EncryptionHandle::from_container(&self.container);
        handle.wrap_opt(row).await
    }

    async fn prepare(&mut self, query: &str) -> Result<AwsStatement, Error> {
        let ctx = self.container.pipeline_context().with_sql(query);
        let ctx_ref = &ctx;
        // The terminal returns the exact SQL it prepared so the handle is paired
        // with that text rather than a second computation from the context.
        let (statement, connection_id, effective) = run_execute(
            self.container.plugins(),
            ctx_ref,
            &DBMethod::new(db_method::PREPARE, false, false, false, false),
            move |mut w| async move {
                // A prepared statement's SQL is fixed server-side, so the rewrite
                // has to happen here: the server never parses annotated SQL.
                let effective = effective_prepare_sql(ctx_ref, query);
                // The handle is bound to this connection; record which one it is.
                let connection_id = w.connection_id();
                let r = w
                    .inner_mut()
                    .prepare(&effective)
                    .await
                    .map(|statement| (statement, connection_id, effective))
                    .map_err(pg_wrapper_error);
                (w, r)
            },
        )
        .await?;
        Ok(prepared_statement(
            &ctx,
            statement,
            connection_id,
            effective,
        ))
    }

    async fn prepare_typed(
        &mut self,
        query: &str,
        parameter_types: &[Type],
    ) -> Result<AwsStatement, Error> {
        let ctx = self.container.pipeline_context().with_sql(query);
        let ctx_ref = &ctx;
        let (statement, connection_id, effective) = run_execute(
            self.container.plugins(),
            ctx_ref,
            &DBMethod::new(db_method::PREPARE_TYPED, false, false, false, false),
            move |mut w| async move {
                let effective = effective_prepare_sql(ctx_ref, query);
                // The handle is bound to this connection; record which one it is.
                let connection_id = w.connection_id();
                let r = w
                    .inner_mut()
                    .prepare_typed(&effective, parameter_types)
                    .await
                    .map(|statement| (statement, connection_id, effective))
                    .map_err(pg_wrapper_error);
                (w, r)
            },
        )
        .await?;
        Ok(prepared_statement(
            &ctx,
            statement,
            connection_id,
            effective,
        ))
    }

    async fn batch_execute(&mut self, query: &str) -> Result<(), Error> {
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
                    .map_err(pg_wrapper_error);
                (w, r)
            },
        )
        .await
    }

    async fn simple_query(&mut self, query: &str) -> Result<Vec<SimpleQueryMessage>, Error> {
        // The simple protocol cannot describe its result columns, so an encrypted
        // column would read back as ciphertext. Refuse when the SQL names a table
        // with encrypted columns.
        EncryptionHandle::from_container(&self.container)
            .guard_simple_query(query)
            .await?;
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
                    .map_err(pg_wrapper_error);
                (w, r)
            },
        )
        .await
    }
}
