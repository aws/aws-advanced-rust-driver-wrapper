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

use crate::connection::error_to_sqlx;
use crate::connection_props::SqlxPgConnectionStringParser;
use crate::dialect::SqlxPgDriverDialect;
use crate::query_executor::sqlx_to_error;
use aws_advanced_rust_driver_wrapper_core::db_method::{self, DBMethod};
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, Error, FullServiceContainer, TransactionState, run_execute,
};
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use sqlx::postgres::{PgQueryResult, PgRow, PgStatement, PgTransactionManager, PgTypeInfo};
use sqlx::{Describe, Either, Error as SqlxError, Executor, Postgres, TransactionManager};

fn tx_unknown_error() -> Error {
    Error::Failover(
        aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError::TransactionStateUnknown {
            cause: "transaction state is unknown due to failover/disconnect".into(),
            new_host: String::new(),
        },
    )
}

fn tx_not_active_error() -> Error {
    Error::configuration("transaction is not active")
}

#[derive(Debug)]
pub struct AwsPgTransaction<'a> {
    pub(crate) container:
        &'a FullServiceContainer<SqlxPgDriverDialect, SqlxPgConnectionStringParser>,
}

impl<'a> AwsPgTransaction<'a> {
    pub fn commit(self) -> BoxFuture<'a, Result<(), SqlxError>> {
        Box::pin(async move {
            let ctx = self.container.pipeline_context();
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::COMMIT, false, false, false, false),
                |mut w| async move {
                    if w.transaction_state() == TransactionState::Unknown {
                        return (w, Err(tx_unknown_error()));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Ok(()));
                    }
                    let r = PgTransactionManager::commit(w.inner_mut())
                        .await
                        .map_err(sqlx_to_error);
                    (w, r)
                },
            )
            .await
            .map_err(error_to_sqlx)
        })
    }

    pub fn rollback(self) -> BoxFuture<'a, Result<(), SqlxError>> {
        Box::pin(async move {
            let ctx = self.container.pipeline_context();
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::ROLLBACK, false, false, false, false),
                |mut w| async move {
                    if w.transaction_state() == TransactionState::Unknown {
                        return (w, Err(tx_unknown_error()));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Ok(()));
                    }
                    let r = PgTransactionManager::rollback(w.inner_mut())
                        .await
                        .map_err(sqlx_to_error);
                    (w, r)
                },
            )
            .await
            .map_err(error_to_sqlx)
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
    ) -> BoxStream<'e, Result<Either<PgQueryResult, PgRow>, SqlxError>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, Postgres>,
    {
        let this = self;
        let sql_owned = query.sql().to_owned();
        Box::pin(async_stream::stream! {
            // Contract: attach the query's SQL (raw or statement-backed, via
            // Execute::sql()) so plugins can read it through ctx.sql.
            // Exercised by the sqlx connectivity integration tests.
            let ctx = this.container.pipeline_context().with_sql(&sql_owned);
            let collected = run_execute(
                    this.container.plugins(),
                    &ctx,
                    &DBMethod::new(db_method::FETCH_MANY, false, false, false, false),
                    |mut w| async move {
                        if w.transaction_state() == TransactionState::Unknown { return (w, Err(tx_unknown_error())); }
                        if w.transaction_state() != TransactionState::Active { return (w, Err(tx_not_active_error())); }
                        let r = {
                            use futures_util::TryStreamExt;
                            w.inner_mut().fetch_many(query).try_collect::<Vec<_>>().await
                                .map_err(sqlx_to_error)
                        };
                        (w, r)
                    },
                )
                .await;
            match collected {
                Ok(vec) => { for item in vec { yield Ok(item); } }
                Err(e) => yield Err(error_to_sqlx(e)),
            }
        })
    }

    fn fetch_optional<'e, 'q, E>(self, query: E) -> BoxFuture<'e, Result<Option<PgRow>, SqlxError>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, Postgres>,
    {
        let this = self;
        let sql_owned = query.sql().to_owned();
        Box::pin(async move {
            // Contract: attach the query's SQL (raw or statement-backed, via
            // Execute::sql()) so plugins can read it through ctx.sql.
            // Exercised by the sqlx connectivity integration tests.
            let ctx = this.container.pipeline_context().with_sql(&sql_owned);
            run_execute(
                this.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::FETCH_OPTIONAL, false, false, false, false),
                |mut w| async move {
                    if w.transaction_state() == TransactionState::Unknown {
                        return (w, Err(tx_unknown_error()));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Err(tx_not_active_error()));
                    }
                    let r = w
                        .inner_mut()
                        .fetch_optional(query)
                        .await
                        .map_err(sqlx_to_error);
                    (w, r)
                },
            )
            .await
            .map_err(error_to_sqlx)
        })
    }

    fn prepare_with<'e, 'q>(
        self,
        sql: &'q str,
        parameters: &'e [PgTypeInfo],
    ) -> BoxFuture<'e, Result<PgStatement<'q>, SqlxError>>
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
                        return (
                            w,
                            Err(SqlxError::Protocol("transaction state unknown".into())),
                        );
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Err(SqlxError::Protocol("transaction not active".into())));
                    }
                    let r = w.inner_mut().prepare_with(sql, parameters).await;
                    (w, r)
                })
                .await
                .ok_or_else(|| SqlxError::Protocol("connection wrapper not available".into()))?
        })
    }

    fn describe<'e, 'q>(self, sql: &'q str) -> BoxFuture<'e, Result<Describe<Postgres>, SqlxError>>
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
                        return (
                            w,
                            Err(SqlxError::Protocol("transaction state unknown".into())),
                        );
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Err(SqlxError::Protocol("transaction not active".into())));
                    }
                    let r = w.inner_mut().describe(sql).await;
                    (w, r)
                })
                .await
                .ok_or_else(|| SqlxError::Protocol("connection wrapper not available".into()))?
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError;
    use rstest::*;

    // =========================================================================
    // tx_unknown_error — structure validation
    // =========================================================================

    #[rstest]
    fn tx_unknown_error_is_failover_variant() {
        let err = tx_unknown_error();
        assert!(matches!(err, Error::Failover(_)));
    }

    #[rstest]
    fn tx_unknown_error_is_transaction_state_unknown() {
        let err = tx_unknown_error();
        match err {
            Error::Failover(FailoverError::TransactionStateUnknown { cause, new_host }) => {
                assert!(!cause.to_string().is_empty());
                assert_eq!(new_host, "");
            }
            other => panic!("expected TransactionStateUnknown, got: {:?}", other),
        }
    }

    // =========================================================================
    // tx_not_active_error — structure validation
    // =========================================================================

    #[rstest]
    fn tx_not_active_error_is_configuration_variant() {
        let err = tx_not_active_error();
        assert!(matches!(err, Error::Configuration(_)));
    }

    #[rstest]
    fn tx_not_active_error_message_mentions_not_active() {
        let err = tx_not_active_error();
        match err {
            Error::Configuration(msg) => {
                assert!(msg.contains("not active"), "message was: {msg}");
            }
            other => panic!("expected Configuration, got: {:?}", other),
        }
    }
}
