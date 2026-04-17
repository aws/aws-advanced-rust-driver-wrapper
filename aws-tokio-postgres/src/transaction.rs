//! Transaction guard for aws-tokio-postgres.
//!
//! Uses FullServiceContainer for execute and plugin service access.

use async_trait::async_trait;
use aws_advanced_rust_wrapper_core::{ClientWrapper, FullServiceContainer, TransactionState};
use crate::dialect::TokioDriverDialect;
use crate::error::WrapError;
use crate::generic_client::AwsGenericClient;
use std::marker::PhantomData;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Row, SimpleQueryMessage, Socket, Statement, ToStatement};

fn execute_error_to_wrap(e: aws_advanced_rust_wrapper_core::plugin_manager::ExecuteError) -> WrapError {
    WrapError::Execute(e)
}

fn ensure_transaction_usable(state: TransactionState) -> Result<(), WrapError> {
    match state {
        TransactionState::Active => Ok(()),
        TransactionState::Unknown => Err(WrapError::TransactionStateUnknown),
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
    pub(crate) container: &'a FullServiceContainer<TokioDriverDialect<Tls>>,
    _tls: PhantomData<Tls>,
}

impl<'a, Tls> AwsTransaction<'a, Tls>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    pub(crate) fn new(
        container: &'a FullServiceContainer<TokioDriverDialect<Tls>>,
    ) -> Self {
        Self {
            container,
            _tls: PhantomData,
        }
    }

    pub async fn commit(self) -> Result<(), WrapError> {
        self.container
            .execute("commit", |w| async {
                ensure_transaction_usable(w.transaction_state())?;
                if w.transaction_state() != TransactionState::Active {
                    return Ok::<(), WrapError>(());
                }
                let r = w.inner_mut().batch_execute("COMMIT").await.map_err(WrapError::Driver);
                if r.is_ok() {
                    w.set_transaction_state(TransactionState::None);
                }
                r
            })
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r)
    }

    pub async fn rollback(self) -> Result<(), WrapError> {
        self.container
            .execute("rollback", |w| async {
                ensure_transaction_usable(w.transaction_state())?;
                if w.transaction_state() != TransactionState::Active {
                    return Ok::<(), WrapError>(());
                }
                let r = w.inner_mut().batch_execute("ROLLBACK").await.map_err(WrapError::Driver);
                if r.is_ok() {
                    w.set_transaction_state(TransactionState::None);
                }
                r
            })
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r)
    }
}

#[async_trait]
impl<'a, Tls> AwsGenericClient for AwsTransaction<'a, Tls>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    async fn execute<T>(&mut self, statement: &T, params: &[&(dyn ToSql + Sync)]) -> Result<u64, WrapError>
    where T: ?Sized + ToStatement + Sync + Send {
        self.container.execute("execute", |w| async {
            ensure_transaction_usable(w.transaction_state())?;
            if w.transaction_state() != TransactionState::Active { return Err(WrapError::TransactionNotActive); }
            w.inner_mut().execute(statement, params).await.map_err(WrapError::Driver)
        }).await.map_err(execute_error_to_wrap).and_then(|r| r)
    }

    async fn query<T>(&mut self, statement: &T, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, WrapError>
    where T: ?Sized + ToStatement + Sync + Send {
        self.container.execute("query", |w| async {
            ensure_transaction_usable(w.transaction_state())?;
            if w.transaction_state() != TransactionState::Active { return Err(WrapError::TransactionNotActive); }
            w.inner_mut().query(statement, params).await.map_err(WrapError::Driver)
        }).await.map_err(execute_error_to_wrap).and_then(|r| r)
    }

    async fn query_one<T>(&mut self, statement: &T, params: &[&(dyn ToSql + Sync)]) -> Result<Row, WrapError>
    where T: ?Sized + ToStatement + Sync + Send {
        self.container.execute("query_one", |w| async {
            ensure_transaction_usable(w.transaction_state())?;
            if w.transaction_state() != TransactionState::Active { return Err(WrapError::TransactionNotActive); }
            w.inner_mut().query_one(statement, params).await.map_err(WrapError::Driver)
        }).await.map_err(execute_error_to_wrap).and_then(|r| r)
    }

    async fn query_opt<T>(&mut self, statement: &T, params: &[&(dyn ToSql + Sync)]) -> Result<Option<Row>, WrapError>
    where T: ?Sized + ToStatement + Sync + Send {
        self.container.execute("query_opt", |w| async {
            ensure_transaction_usable(w.transaction_state())?;
            if w.transaction_state() != TransactionState::Active { return Err(WrapError::TransactionNotActive); }
            w.inner_mut().query_opt(statement, params).await.map_err(WrapError::Driver)
        }).await.map_err(execute_error_to_wrap).and_then(|r| r)
    }

    async fn prepare(&mut self, query: &str) -> Result<Statement, WrapError> {
        self.container.execute("prepare", |w| async {
            ensure_transaction_usable(w.transaction_state())?;
            if w.transaction_state() != TransactionState::Active { return Err(WrapError::TransactionNotActive); }
            w.inner_mut().prepare(query).await.map_err(WrapError::Driver)
        }).await.map_err(execute_error_to_wrap).and_then(|r| r)
    }

    async fn prepare_typed(&mut self, query: &str, parameter_types: &[Type]) -> Result<Statement, WrapError> {
        self.container.execute("prepare_typed", |w| async {
            ensure_transaction_usable(w.transaction_state())?;
            if w.transaction_state() != TransactionState::Active { return Err(WrapError::TransactionNotActive); }
            w.inner_mut().prepare_typed(query, parameter_types).await.map_err(WrapError::Driver)
        }).await.map_err(execute_error_to_wrap).and_then(|r| r)
    }

    async fn batch_execute(&mut self, query: &str) -> Result<(), WrapError> {
        self.container.execute("batch_execute", |w| async {
            ensure_transaction_usable(w.transaction_state())?;
            if w.transaction_state() != TransactionState::Active { return Err(WrapError::TransactionNotActive); }
            w.inner_mut().batch_execute(query).await.map_err(WrapError::Driver)
        }).await.map_err(execute_error_to_wrap).and_then(|r| r)
    }

    async fn simple_query(&mut self, query: &str) -> Result<Vec<SimpleQueryMessage>, WrapError> {
        self.container.execute("simple_query", |w| async {
            ensure_transaction_usable(w.transaction_state())?;
            if w.transaction_state() != TransactionState::Active { return Err(WrapError::TransactionNotActive); }
            w.inner_mut().simple_query(query).await.map_err(WrapError::Driver)
        }).await.map_err(execute_error_to_wrap).and_then(|r| r)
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
        self.container.plugin_service().with_client_wrapper_mut(|w| {
            if w.transaction_state() == TransactionState::Active {
                w.set_transaction_state(TransactionState::None);
            }
        });
    }
}
