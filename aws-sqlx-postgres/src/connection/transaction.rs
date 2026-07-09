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

//! SQLx-style transaction guard.
//!
//! Routes every query through FullServiceContainer with transaction-state checks.

use crate::connection_props::SqlxPgConnectionStringParser;
use crate::dialect::SqlxDriverDialect;
use aws_advanced_rust_driver_wrapper_core::db_method::DBMethod;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, FullServiceContainer, TransactionState, run_execute,
};
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use sqlx::postgres::{PgQueryResult, PgRow, PgStatement, PgTransactionManager, PgTypeInfo};
use sqlx::{Describe, Either, Error, Executor, Postgres, TransactionManager};

fn tx_unknown_error() -> Error {
    Error::Protocol("transaction state is unknown due to failover/disconnect".into())
}

fn tx_not_active_error() -> Error {
    Error::Protocol("transaction is not active".into())
}

#[derive(Debug)]
pub struct AwsPgTransaction<'a> {
    pub(crate) container: &'a FullServiceContainer<SqlxDriverDialect, SqlxPgConnectionStringParser>,
}

impl<'a> AwsPgTransaction<'a> {
    pub fn commit(self) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let ctx = self.container.pipeline_context();
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new("commit", false, false, false, false),
                |mut w| async move {
                    if w.transaction_state() == TransactionState::Unknown {
                        return (w, Err(tx_unknown_error()));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Ok(()));
                    }
                    let r = PgTransactionManager::commit(w.inner_mut()).await;
                    if r.is_ok() {
                        w.set_transaction_state(TransactionState::None);
                    }
                    (w, r)
                },
            )
            .await
            .map_err(|_| Error::PoolTimedOut)?
        })
    }

    pub fn rollback(self) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let ctx = self.container.pipeline_context();
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new("rollback", false, false, false, false),
                |mut w| async move {
                    if w.transaction_state() == TransactionState::Unknown {
                        return (w, Err(tx_unknown_error()));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Ok(()));
                    }
                    let r = PgTransactionManager::rollback(w.inner_mut()).await;
                    if r.is_ok() {
                        w.set_transaction_state(TransactionState::None);
                    }
                    (w, r)
                },
            )
            .await
            .map_err(|_| Error::PoolTimedOut)?
        })
    }
}

impl<'a> Drop for AwsPgTransaction<'a> {
    fn drop(&mut self) {
        self.container
            .plugin_service()
            .with_client_wrapper_mut(|w| {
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
            let ctx = this.container.pipeline_context();
            let collected = run_execute(
                    this.container.plugins(),
                    &ctx,
                    &DBMethod::new("fetch_many", false, false, false, false),
                    |mut w| async move {
                        if w.transaction_state() == TransactionState::Unknown { return (w, Err(tx_unknown_error())); }
                        if w.transaction_state() != TransactionState::Active { return (w, Err(tx_not_active_error())); }
                        let r = {
                            use futures_util::TryStreamExt;
                            w.inner_mut().fetch_many(query).try_collect::<Vec<_>>().await
                        };
                        (w, r)
                    },
                )
                .await;
            match collected {
                Ok(Ok(vec)) => { for item in vec { yield Ok(item); } }
                Ok(Err(e)) => yield Err(e),
                Err(_) => yield Err(Error::PoolTimedOut),
            }
        })
    }

    fn fetch_optional<'e, 'q, E>(self, query: E) -> BoxFuture<'e, Result<Option<PgRow>, Error>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, Postgres>,
    {
        let this = self;
        Box::pin(async move {
            let ctx = this.container.pipeline_context();
            run_execute(
                this.container.plugins(),
                &ctx,
                &DBMethod::new("fetch_optional", false, false, false, false),
                |mut w| async move {
                    if w.transaction_state() == TransactionState::Unknown {
                        return (w, Err(tx_unknown_error()));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Err(tx_not_active_error()));
                    }
                    let r = w.inner_mut().fetch_optional(query).await;
                    (w, r)
                },
            )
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
            this.container
                .plugin_service()
                .with_client_wrapper_async(|mut w| async move {
                    if w.transaction_state() == TransactionState::Unknown {
                        return (w, Err(tx_unknown_error()));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Err(tx_not_active_error()));
                    }
                    let r = w.inner_mut().prepare_with(sql, parameters).await;
                    (w, r)
                })
                .await
                .ok_or(Error::PoolTimedOut)?
        })
    }

    fn describe<'e, 'q>(self, sql: &'q str) -> BoxFuture<'e, Result<Describe<Postgres>, Error>>
    where
        'q: 'e,
        'c: 'e,
    {
        let this = self;
        Box::pin(async move {
            this.container
                .plugin_service()
                .with_client_wrapper_async(|mut w| async move {
                    if w.transaction_state() == TransactionState::Unknown {
                        return (w, Err(tx_unknown_error()));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Err(tx_not_active_error()));
                    }
                    let r = w.inner_mut().describe(sql).await;
                    (w, r)
                })
                .await
                .ok_or(Error::PoolTimedOut)?
        })
    }
}
