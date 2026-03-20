//! Transaction guard for aws-tokio-postgres.
//!
//! Uses ConnectionPluginManager::execute with transaction-state checks.

use aws_advanced_rust_wrapper_core::{ClientWrapper, ConnectionPluginManager, TransactionState};
use crate::dialect::TokioDriverDialect;
use crate::error::WrapError;
use std::marker::PhantomData;
use tokio_postgres::Socket;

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

/// Transaction guard. All queries and commit/rollback go through the plugin manager.
#[derive(Debug)]
pub struct AwsTransaction<'a, Tls>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<Socket>>::Future: Send,
{
    pub(crate) plugin_manager: &'a mut ConnectionPluginManager<TokioDriverDialect<Tls>>,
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
        plugin_manager: &'a mut ConnectionPluginManager<TokioDriverDialect<Tls>>,
    ) -> Self {
        Self {
            plugin_manager,
            _tls: PhantomData,
        }
    }

    /// Commit the transaction.
    pub async fn commit(self) -> Result<(), WrapError> {
        self.plugin_manager
            .execute(|w| async {
                ensure_transaction_usable(w.transaction_state())?;
                if !w.in_transaction() {
                    return Ok::<(), WrapError>(());
                }
                let r = w.inner_mut().batch_execute("COMMIT").await.map_err(WrapError::Driver);
                if r.is_ok() {
                    w.set_in_transaction(false);
                }
                r
            })
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r)?;
        Ok(())
    }

    /// Roll back the transaction.
    pub async fn rollback(self) -> Result<(), WrapError> {
        self.plugin_manager
            .execute(|w| async {
                ensure_transaction_usable(w.transaction_state())?;
                if !w.in_transaction() {
                    return Ok::<(), WrapError>(());
                }
                let r = w
                    .inner_mut()
                    .batch_execute("ROLLBACK")
                    .await
                    .map_err(WrapError::Driver);
                if r.is_ok() {
                    w.set_in_transaction(false);
                }
                r
            })
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r)?;
        Ok(())
    }

    /// Execute a statement, returning the resulting rows.
    pub async fn query<S>(
        &mut self,
        statement: &S,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<Vec<tokio_postgres::Row>, WrapError>
    where
        S: ?Sized + tokio_postgres::ToStatement,
    {
        self.plugin_manager
            .execute(|w| async {
                ensure_transaction_usable(w.transaction_state())?;
                if !w.in_transaction() {
                    return Err(WrapError::TransactionNotActive);
                }
                w.inner_mut()
                    .query(statement, params)
                    .await
                    .map_err(WrapError::Driver)
            })
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r)
    }

    /// Execute a statement that returns exactly one row.
    pub async fn query_one<S>(
        &mut self,
        statement: &S,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<tokio_postgres::Row, WrapError>
    where
        S: ?Sized + tokio_postgres::ToStatement,
    {
        self.plugin_manager
            .execute(|w| async {
                ensure_transaction_usable(w.transaction_state())?;
                if !w.in_transaction() {
                    return Err(WrapError::TransactionNotActive);
                }
                w.inner_mut()
                    .query_one(statement, params)
                    .await
                    .map_err(WrapError::Driver)
            })
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r)
    }

    /// Execute a statement that returns zero or one row.
    pub async fn query_opt<S>(
        &mut self,
        statement: &S,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<Option<tokio_postgres::Row>, WrapError>
    where
        S: ?Sized + tokio_postgres::ToStatement,
    {
        self.plugin_manager
            .execute(|w| async {
                ensure_transaction_usable(w.transaction_state())?;
                if !w.in_transaction() {
                    return Err(WrapError::TransactionNotActive);
                }
                w.inner_mut()
                    .query_opt(statement, params)
                    .await
                    .map_err(WrapError::Driver)
            })
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r)
    }

    /// Execute a statement, returning the number of rows modified.
    pub async fn execute<S>(
        &mut self,
        statement: &S,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<u64, WrapError>
    where
        S: ?Sized + tokio_postgres::ToStatement,
    {
        self.plugin_manager
            .execute(|w| async {
                ensure_transaction_usable(w.transaction_state())?;
                if !w.in_transaction() {
                    return Err(WrapError::TransactionNotActive);
                }
                w.inner_mut()
                    .execute(statement, params)
                    .await
                    .map_err(WrapError::Driver)
            })
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r)
    }

    /// Create a prepared statement (valid for the duration of the transaction).
    pub async fn prepare(
        &mut self,
        query: &str,
    ) -> Result<tokio_postgres::Statement, WrapError> {
        self.plugin_manager
            .execute(|w| async {
                ensure_transaction_usable(w.transaction_state())?;
                if !w.in_transaction() {
                    return Err(WrapError::TransactionNotActive);
                }
                w.inner_mut()
                    .prepare(query)
                    .await
                    .map_err(WrapError::Driver)
            })
            .await
            .map_err(execute_error_to_wrap)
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
        let _ = self.plugin_manager.execute_sync(|w| {
            if w.in_transaction() {
                w.set_in_transaction(false);
            }
        });
    }
}
