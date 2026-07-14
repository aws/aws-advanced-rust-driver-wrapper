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
use crate::query_executor::sqlx_plugin_error;
use aws_advanced_rust_driver_wrapper_core::db_method::DBMethod;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, FullServiceContainer, PluginError, TransactionState, run_execute,
};
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use sqlx::postgres::{PgQueryResult, PgRow, PgStatement, PgTransactionManager, PgTypeInfo};
use sqlx::{Describe, Either, Error, Executor, Postgres, TransactionManager};

/// Convert a PluginError back to sqlx::Error at the Executor trait boundary.
///
/// The plugin chain operates on `PluginError` (driver-agnostic) so that plugins
/// like failover can classify errors via `ErrorInfo` without driver-specific types.
/// However, sqlx's `Executor` trait requires `Result<T, sqlx::Error>` at the public
/// API boundary. This function recovers the original `sqlx::Error` from the boxed
/// source inside `DriverError` via downcast — this is safe because we know the sqlx
/// crate is the one that boxed it in the first place (via `sqlx_plugin_error`).
/// For non-driver errors (failover, config), falls back to `Error::Protocol`.
fn plugin_error_to_sqlx(e: PluginError) -> sqlx::Error {
    match e {
        PluginError::Driver(de) => match de.source.downcast::<sqlx::Error>() {
            Ok(sqlx_err) => *sqlx_err,
            Err(other) => Error::Protocol(other.to_string()),
        },
        other => Error::Protocol(other.to_string()),
    }
}

fn tx_unknown_error() -> PluginError {
    PluginError::Failover(
        aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError::TransactionStateUnknown {
            cause: "transaction state is unknown due to failover/disconnect".into(),
            new_host: String::new(),
        },
    )
}

fn tx_not_active_error() -> PluginError {
    PluginError::configuration("transaction is not active")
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
                    let r = PgTransactionManager::commit(w.inner_mut())
                        .await
                        .map_err(sqlx_plugin_error);
                    if r.is_ok() {
                        w.set_transaction_state(TransactionState::None);
                    }
                    (w, r)
                },
            )
            .await
            .map_err(plugin_error_to_sqlx)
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
                    let r = PgTransactionManager::rollback(w.inner_mut())
                        .await
                        .map_err(sqlx_plugin_error);
                    if r.is_ok() {
                        w.set_transaction_state(TransactionState::None);
                    }
                    (w, r)
                },
            )
            .await
            .map_err(plugin_error_to_sqlx)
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
        let sql_owned = query.sql().to_owned();
        Box::pin(async_stream::stream! {
            let ctx = this.container.pipeline_context().with_sql(&sql_owned);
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
                                .map_err(sqlx_plugin_error)
                        };
                        (w, r)
                    },
                )
                .await;
            match collected {
                Ok(vec) => { for item in vec { yield Ok(item); } }
                Err(e) => yield Err(plugin_error_to_sqlx(e)),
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
        let sql_owned = query.sql().to_owned();
        Box::pin(async move {
            let ctx = this.container.pipeline_context().with_sql(&sql_owned);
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
                    let r = w
                        .inner_mut()
                        .fetch_optional(query)
                        .await
                        .map_err(sqlx_plugin_error);
                    (w, r)
                },
            )
            .await
            .map_err(plugin_error_to_sqlx)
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
                        return (w, Err(Error::Protocol("transaction state unknown".into())));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Err(Error::Protocol("transaction not active".into())));
                    }
                    let r = w.inner_mut().prepare_with(sql, parameters).await;
                    (w, r)
                })
                .await
                .ok_or_else(|| Error::Protocol("connection wrapper not available".into()))?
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
                        return (w, Err(Error::Protocol("transaction state unknown".into())));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Err(Error::Protocol("transaction not active".into())));
                    }
                    let r = w.inner_mut().describe(sql).await;
                    (w, r)
                })
                .await
                .ok_or_else(|| Error::Protocol("connection wrapper not available".into()))?
        })
    }
}
