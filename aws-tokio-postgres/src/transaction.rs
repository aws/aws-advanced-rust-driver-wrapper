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
use async_trait::async_trait;
use aws_advanced_rust_driver_wrapper_core::Error;
use aws_advanced_rust_driver_wrapper_core::db_method::{self, DBMethod};
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, FullServiceContainer, TransactionState, run_execute,
};
use std::marker::PhantomData;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{SimpleQueryMessage, Socket};

fn tx_unknown_error() -> Error {
    Error::Failover(
        aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError::TransactionStateUnknown {
            cause: "transaction state unknown due to failover/disconnect".into(),
        },
    )
}

/// Why a statement cannot run in the transaction, or `None` if it can.
fn transaction_state_error(state: TransactionState) -> Option<Error> {
    match state {
        TransactionState::Active => None,
        TransactionState::Unknown => Some(tx_unknown_error()),
        TransactionState::None => Some(Error::configuration("transaction is not active")),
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

    /// Commits the transaction. Fails with "transaction is not active" instead
    /// of reporting success when there is no open transaction to commit, for
    /// example after a raw `ROLLBACK` run through the guard or after failover
    /// replaced the connection.
    pub async fn commit(self) -> Result<(), Error> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new(db_method::COMMIT, false, false, false, false),
            |mut w| async move {
                if let Some(e) = transaction_state_error(w.transaction_state()) {
                    return (w, Err(e));
                }
                let r = w
                    .inner_mut()
                    .batch_execute("COMMIT")
                    .await
                    .map_err(pg_wrapper_error);
                (w, r)
            },
        )
        .await
    }

    pub async fn rollback(self) -> Result<(), Error> {
        let ctx = self.container.pipeline_context();
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new(db_method::ROLLBACK, false, false, false, false),
            |mut w| async move {
                let state = w.transaction_state();
                if state == TransactionState::Unknown {
                    return (w, Err(tx_unknown_error()));
                }
                if state != TransactionState::Active {
                    return (w, Ok(()));
                }
                let r = w.rollback().await;
                (w, r)
            },
        )
        .await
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
                if let Some(e) = transaction_state_error(w.transaction_state()) {
                    return (w, Err(e));
                }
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
        #[cfg(feature = "kms")]
        let encoder = crate::encode_probe::TokioParamEncoder::new(params);
        #[cfg(feature = "kms")]
        {
            ctx = ctx.with_param_encoder(Some(&encoder));
        }
        seed_prepared_analysis(&ctx, statement);
        let ctx_ref = &ctx;
        let rows = run_execute(
            self.container.plugins(),
            ctx_ref,
            &DBMethod::new(db_method::QUERY, false, false, false, false),
            move |mut w| async move {
                if let Some(e) = transaction_state_error(w.transaction_state()) {
                    return (w, Err(e));
                }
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
        let handle = EncryptionHandle::from_container(self.container);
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
        #[cfg(feature = "kms")]
        let encoder = crate::encode_probe::TokioParamEncoder::new(params);
        #[cfg(feature = "kms")]
        {
            ctx = ctx.with_param_encoder(Some(&encoder));
        }
        seed_prepared_analysis(&ctx, statement);
        let ctx_ref = &ctx;
        let row = run_execute(
            self.container.plugins(),
            ctx_ref,
            &DBMethod::new(db_method::QUERY_ONE, false, false, false, false),
            move |mut w| async move {
                if let Some(e) = transaction_state_error(w.transaction_state()) {
                    return (w, Err(e));
                }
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
        let handle = EncryptionHandle::from_container(self.container);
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
        #[cfg(feature = "kms")]
        let encoder = crate::encode_probe::TokioParamEncoder::new(params);
        #[cfg(feature = "kms")]
        {
            ctx = ctx.with_param_encoder(Some(&encoder));
        }
        seed_prepared_analysis(&ctx, statement);
        let ctx_ref = &ctx;
        let row = run_execute(
            self.container.plugins(),
            ctx_ref,
            &DBMethod::new(db_method::QUERY_OPT, false, false, false, false),
            move |mut w| async move {
                if let Some(e) = transaction_state_error(w.transaction_state()) {
                    return (w, Err(e));
                }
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
        let handle = EncryptionHandle::from_container(self.container);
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
                if let Some(e) = transaction_state_error(w.transaction_state()) {
                    return (w, Err(e));
                }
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
                if let Some(e) = transaction_state_error(w.transaction_state()) {
                    return (w, Err(e));
                }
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
                if let Some(e) = transaction_state_error(w.transaction_state()) {
                    return (w, Err(e));
                }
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
        EncryptionHandle::from_container(self.container)
            .guard_simple_query(query)
            .await?;
        let ctx = self.container.pipeline_context().with_sql(query);
        run_execute(
            self.container.plugins(),
            &ctx,
            &DBMethod::new(db_method::SIMPLE_QUERY, false, false, false, false),
            |mut w| async move {
                if let Some(e) = transaction_state_error(w.transaction_state()) {
                    return (w, Err(e));
                }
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

impl<'a, Tls> Drop for AwsTransaction<'a, Tls>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<Socket>>::Future: Send,
{
    fn drop(&mut self) {
        // Drop cannot await, so queue a ROLLBACK on the connection the way the
        // driver's own transaction guard does. It is sent ahead of the next call.
        self.container
            .plugin_service()
            .with_client_wrapper_mut(|w| {
                if w.transaction_state() == TransactionState::Active {
                    w.inner_mut().__private_api_rollback(None);
                    w.set_transaction_state(TransactionState::None);
                }
            });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError;
    use rstest::*;

    #[derive(Debug, PartialEq)]
    enum Outcome {
        Allowed,
        TransactionStateUnknown,
        NotActive,
    }

    fn outcome(err: Option<Error>) -> Outcome {
        match err {
            None => Outcome::Allowed,
            Some(Error::Failover(FailoverError::TransactionStateUnknown { .. })) => {
                Outcome::TransactionStateUnknown
            }
            Some(Error::Configuration(msg)) if msg.contains("not active") => Outcome::NotActive,
            Some(other) => panic!("unexpected error: {other:?}"),
        }
    }

    #[rstest]
    #[case::active(TransactionState::Active, Outcome::Allowed)]
    #[case::unknown(TransactionState::Unknown, Outcome::TransactionStateUnknown)]
    #[case::not_active(TransactionState::None, Outcome::NotActive)]
    fn transaction_state_error_outcome(#[case] state: TransactionState, #[case] expected: Outcome) {
        assert_eq!(outcome(transaction_state_error(state)), expected);
    }
}
