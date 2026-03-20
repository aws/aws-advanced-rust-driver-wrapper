//! AWS-wrapped tokio-postgres client.
//!
//! `AwsClient` only calls the open pipeline; the dialect's create_client_wrapper
//! opens the connection inside the ClientWrapper constructor.

use aws_advanced_rust_wrapper_core::{
    plugin_manager::ExecuteError, ClientWrapper, ConnectionPluginManager, TransactionState,
};
use std::sync::Arc;

use crate::connection_props::TokioPgConnectionProps;
use crate::dialect::{TokioDriverDialect, TopologyQueryError};
use crate::error::WrapError;
use crate::transaction::AwsTransaction;

fn execute_error_to_wrap(e: ExecuteError) -> WrapError {
    WrapError::Execute(e)
}

/// AWS-wrapped tokio-postgres client. Use with `connect(conn_str, tls)`.
/// Only calls the open pipeline; the dialect creates the wrapper, which opens the connection in its constructor.
#[derive(Debug)]
pub struct AwsClient<Tls>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    pub(crate) plugin_manager: ConnectionPluginManager<TokioDriverDialect<Tls>>,
}

impl<Tls> AwsClient<Tls>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    /// Connect using a libpq-style connection string and the given TLS connector.
    /// Calls the open pipeline only; the dialect's create_client_wrapper opens the connection in the wrapper constructor.
    pub async fn connect(conn_str: &str, tls: Tls) -> Result<Self, TopologyQueryError> {
        let props = TokioPgConnectionProps::from_connection_string(conn_str)
            .map_err(TopologyQueryError::Driver)?;
        let dialect = TokioDriverDialect::new(tls);
        let mut plugin_manager = ConnectionPluginManager::new(Arc::new(dialect), props);
        plugin_manager.open().await?;
        Ok(Self { plugin_manager })
    }

    /// Begin a transaction. Same API as `tokio_postgres::Client::transaction`.
    /// All subsequent queries on the returned guard go through the same pipeline.
    pub async fn transaction(&mut self) -> Result<AwsTransaction<'_, Tls>, WrapError> {
        self.plugin_manager
            .execute(|w| async {
                let r = w.inner_mut().batch_execute("BEGIN").await;
                if r.is_ok() {
                    w.set_in_transaction(true);
                }
                r
            })
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver))?;
        Ok(AwsTransaction::new(&mut self.plugin_manager))
    }

    /// Mark the current transaction state as unknown (e.g. failover during tx).
    pub fn mark_transaction_unknown(&mut self) -> Result<(), ExecuteError> {
        self.plugin_manager.execute_sync(|w| {
            if w.in_transaction() {
                w.set_transaction_state(TransactionState::Unknown);
            }
        })
    }

    /// Execute a closure with the inner tokio_postgres::Client (for plugin/advanced use).
    pub async fn execute_with<F, Fut, R>(&mut self, f: F) -> Result<R, ExecuteError>
    where
        F: FnOnce(&mut tokio_postgres::Client) -> Fut,
        Fut: std::future::Future<Output = R>,
    {
        self.plugin_manager.execute(|w| f(w.inner_mut())).await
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
            .execute(|w| w.inner_mut().query(statement, params))
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver))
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
            .execute(|w| w.inner_mut().query_one(statement, params))
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver))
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
            .execute(|w| w.inner_mut().query_opt(statement, params))
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver))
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
            .execute(|w| w.inner_mut().execute(statement, params))
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver))
    }

    /// Create a prepared statement.
    pub async fn prepare(
        &mut self,
        query: &str,
    ) -> Result<tokio_postgres::Statement, WrapError> {
        self.plugin_manager
            .execute(|w| w.inner_mut().prepare(query))
            .await
            .map_err(execute_error_to_wrap)
            .and_then(|r| r.map_err(WrapError::Driver))
    }
}
