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

use crate::connection::plugin_error_to_sqlx;
use crate::connection_props::SqlxMySqlConnectionStringParser;
use crate::dialect::SqlxMySqlDriverDialect;
use crate::query_executor::sqlx_plugin_error;
use aws_advanced_rust_driver_wrapper_core::db_method::{self, DBMethod};
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, FullServiceContainer, PluginError, TransactionState, run_execute,
};
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use sqlx::mysql::{
    MySqlQueryResult, MySqlRow, MySqlStatement, MySqlTransactionManager, MySqlTypeInfo,
};
use sqlx::{Describe, Either, Error, Executor, MySql, TransactionManager};

fn tx_unknown_error() -> PluginError {
    PluginError::Failover(
        aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError::TransactionStateUnknown {
            cause: "transaction state is unknown due to failover/disconnect".into(),
        },
    )
}

fn tx_not_active_error() -> PluginError {
    PluginError::configuration("transaction is not active")
}

#[derive(Debug)]
pub struct AwsMySqlTransaction<'a> {
    pub(crate) container:
        &'a FullServiceContainer<SqlxMySqlDriverDialect, SqlxMySqlConnectionStringParser>,
}

impl<'a> AwsMySqlTransaction<'a> {
    pub fn commit(self) -> BoxFuture<'a, Result<(), Error>> {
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
                    let r = MySqlTransactionManager::commit(w.inner_mut())
                        .await
                        .map_err(sqlx_plugin_error);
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
                &DBMethod::new(db_method::ROLLBACK, false, false, false, false),
                |mut w| async move {
                    if w.transaction_state() == TransactionState::Unknown {
                        return (w, Err(tx_unknown_error()));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Ok(()));
                    }
                    let r = MySqlTransactionManager::rollback(w.inner_mut())
                        .await
                        .map_err(sqlx_plugin_error);
                    (w, r)
                },
            )
            .await
            .map_err(plugin_error_to_sqlx)
        })
    }
}

impl<'a> Drop for AwsMySqlTransaction<'a> {
    fn drop(&mut self) {
        self.container
            .plugin_service()
            .with_client_wrapper_mut(|w| {
                if w.transaction_state() == TransactionState::Active {
                    MySqlTransactionManager::start_rollback(w.inner_mut());
                    w.set_transaction_state(TransactionState::None);
                }
            });
    }
}

impl<'c, 'a> Executor<'c> for &'c mut AwsMySqlTransaction<'a>
where
    'a: 'c,
{
    type Database = MySql;

    fn fetch_many<'e, 'q, E>(
        self,
        query: E,
    ) -> BoxStream<'e, Result<Either<MySqlQueryResult, MySqlRow>, Error>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, MySql>,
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

    fn fetch_optional<'e, 'q, E>(self, query: E) -> BoxFuture<'e, Result<Option<MySqlRow>, Error>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, MySql>,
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
        parameters: &'e [MySqlTypeInfo],
    ) -> BoxFuture<'e, Result<MySqlStatement<'q>, Error>>
    where
        'q: 'e,
        'c: 'e,
    {
        let this = self;
        Box::pin(async move {
            let ctx = this.container.pipeline_context().with_sql(sql);
            run_execute(
                this.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::PREPARE, false, false, false, false),
                |mut w| async move {
                    if w.transaction_state() == TransactionState::Unknown {
                        return (w, Err(tx_unknown_error()));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Err(tx_not_active_error()));
                    }
                    // Owned so the statement outlives the borrow of `sql`. Named
                    // through the trait because `MySqlStatement` has an inherent
                    // `to_owned` as well.
                    let r = w
                        .inner_mut()
                        .prepare_with(sql, parameters)
                        .await
                        .map(|s| sqlx::Statement::to_owned(&s))
                        .map_err(sqlx_plugin_error);
                    (w, r)
                },
            )
            .await
            .map_err(plugin_error_to_sqlx)
        })
    }

    fn describe<'e, 'q>(self, sql: &'q str) -> BoxFuture<'e, Result<Describe<MySql>, Error>>
    where
        'q: 'e,
        'c: 'e,
    {
        let this = self;
        Box::pin(async move {
            let ctx = this.container.pipeline_context().with_sql(sql);
            run_execute(
                this.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::DESCRIBE, false, false, false, false),
                |mut w| async move {
                    if w.transaction_state() == TransactionState::Unknown {
                        return (w, Err(tx_unknown_error()));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Err(tx_not_active_error()));
                    }
                    let r = w.inner_mut().describe(sql).await.map_err(sqlx_plugin_error);
                    (w, r)
                },
            )
            .await
            .map_err(plugin_error_to_sqlx)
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
        assert!(matches!(err, PluginError::Failover(_)));
    }

    #[rstest]
    fn tx_unknown_error_is_transaction_state_unknown() {
        let err = tx_unknown_error();
        match err {
            PluginError::Failover(FailoverError::TransactionStateUnknown { cause }) => {
                assert!(!cause.to_string().is_empty());
            }
            other => panic!("expected TransactionStateUnknown, got: {:?}", other),
        }
    }

    #[rstest]
    fn tx_unknown_error_cause_mentions_failover_or_disconnect() {
        let err = tx_unknown_error();
        match err {
            PluginError::Failover(FailoverError::TransactionStateUnknown { cause, .. }) => {
                let msg = cause.to_string();
                assert!(
                    msg.contains("failover") || msg.contains("disconnect"),
                    "expected cause to mention failover or disconnect, got: {msg}"
                );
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
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[rstest]
    fn tx_not_active_error_message_mentions_not_active() {
        let err = tx_not_active_error();
        match err {
            PluginError::Configuration(msg) => {
                assert!(msg.contains("not active"), "message was: {msg}");
            }
            other => panic!("expected Configuration, got: {:?}", other),
        }
    }

    // =========================================================================
    // Verify error types are distinct
    // =========================================================================

    #[rstest]
    fn unknown_and_not_active_produce_different_variants() {
        let unknown_err = tx_unknown_error();
        let not_active_err = tx_not_active_error();

        assert!(matches!(unknown_err, PluginError::Failover(_)));
        assert!(matches!(not_active_err, PluginError::Configuration(_)));
    }
}
