//! SQLx-style transaction guard.
//!
//! Routes every query through ConnectionPluginManager::execute with transaction-state checks.

use aws_advanced_rust_wrapper_core::{ClientWrapper, ConnectionPluginManager, TransactionState};
use crate::dialect::SqlxDriverDialect;
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use sqlx::postgres::{
    PgQueryResult, PgRow, PgStatement, PgTransactionManager, PgTypeInfo,
};
use sqlx::{Describe, Either, Error, Executor, Postgres, TransactionManager};

fn tx_unknown_error() -> Error {
    Error::Protocol("transaction state is unknown due to failover/disconnect".into())
}

fn tx_not_active_error() -> Error {
    Error::Protocol("transaction is not active".into())
}

#[derive(Debug)]
pub struct AwsPgTransaction<'a> {
    pub(crate) plugin_manager: &'a mut ConnectionPluginManager<SqlxDriverDialect>,
}

impl<'a> AwsPgTransaction<'a> {
    pub fn commit(self) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let res = self
                .plugin_manager
                .execute(|w| async {
                    if w.transaction_state() == TransactionState::Unknown {
                        return Err(tx_unknown_error());
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return Ok(());
                    }
                    let r = PgTransactionManager::commit(w.inner_mut()).await;
                    if r.is_ok() {
                        w.set_transaction_state(TransactionState::None);
                    }
                    r
                })
                .await
                .map_err(|_| Error::PoolTimedOut)?;
            res
        })
    }

    pub fn rollback(self) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let res = self
                .plugin_manager
                .execute(|w| async {
                    if w.transaction_state() == TransactionState::Unknown {
                        return Err(tx_unknown_error());
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return Ok(());
                    }
                    let r = PgTransactionManager::rollback(w.inner_mut()).await;
                    if r.is_ok() {
                        w.set_transaction_state(TransactionState::None);
                    }
                    r
                })
                .await
                .map_err(|_| Error::PoolTimedOut)?;
            res
        })
    }
}

impl<'a> Drop for AwsPgTransaction<'a> {
    fn drop(&mut self) {
        let _ = self.plugin_manager.execute_sync(|w| {
            if w.transaction_state() == TransactionState::Active {
                PgTransactionManager::start_rollback(w.inner_mut());
                w.set_transaction_state(TransactionState::None);
            }
        });
    }
}

impl<'c, 'a> Executor<'c> for &'c mut AwsPgTransaction<'a>
where
    'a: 'c,
{
    type Database = Postgres;

    fn fetch_many<'e, 'q, E>(
        self,
        query: E,
    ) -> BoxStream<'e, Result<Either<PgQueryResult, PgRow>, Error>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, Postgres>,
    {
        let this = self;
        Box::pin(async_stream::stream! {
            let collected = this
                .plugin_manager
                .execute(|w| async {
                    if w.transaction_state() == TransactionState::Unknown {
                        return Err(tx_unknown_error());
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return Err(tx_not_active_error());
                    }
                    {
                        use futures_util::TryStreamExt;
                        let stream = w.inner_mut().fetch_many(query);
                        stream.try_collect::<Vec<_>>().await
                    }
                })
                .await;

            match collected {
                Ok(Ok(vec)) => {
                    for item in vec {
                        yield Ok(item);
                    }
                }
                Ok(Err(e)) => yield Err(e),
                Err(_) => yield Err(Error::PoolTimedOut),
            }
        })
    }

    fn fetch_optional<'e, 'q, E>(
        self,
        query: E,
    ) -> BoxFuture<'e, Result<Option<PgRow>, Error>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, Postgres>,
    {
        let this = self;
        Box::pin(async move {
            this.plugin_manager
                .execute(|w| async {
                    if w.transaction_state() == TransactionState::Unknown {
                        return Err(tx_unknown_error());
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return Err(tx_not_active_error());
                    }
                    w.inner_mut().fetch_optional(query).await
                })
                .await
                .map_err(|_| Error::PoolTimedOut)?
        })
    }

    fn prepare_with<'e, 'q>(
        self,
        sql: &'q str,
        parameters: &'e [PgTypeInfo],
    ) -> BoxFuture<'e, Result<PgStatement<'q>, Error>>
    where
        'q: 'e,
        'c: 'e,
    {
        let this = self;
        Box::pin(async move {
            this.plugin_manager
                .execute(|w| async {
                    if w.transaction_state() == TransactionState::Unknown {
                        return Err(tx_unknown_error());
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return Err(tx_not_active_error());
                    }
                    w.inner_mut().prepare_with(sql, parameters).await
                })
                .await
                .map_err(|_| Error::PoolTimedOut)?
        })
    }

    fn describe<'e, 'q>(
        self,
        sql: &'q str,
    ) -> BoxFuture<'e, Result<Describe<Postgres>, Error>>
    where
        'q: 'e,
        'c: 'e,
    {
        let this = self;
        Box::pin(async move {
            this.plugin_manager
                .execute(|w| async {
                    if w.transaction_state() == TransactionState::Unknown {
                        return Err(tx_unknown_error());
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return Err(tx_not_active_error());
                    }
                    w.inner_mut().describe(sql).await
                })
                .await
                .map_err(|_| Error::PoolTimedOut)?
        })
    }
}
