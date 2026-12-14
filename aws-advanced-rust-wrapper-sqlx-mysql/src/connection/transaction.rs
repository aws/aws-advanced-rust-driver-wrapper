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

use crate::connection::{ForwardedQuery, split_query, wrapper_error_to_sqlx};
use crate::connection_props::SqlxMySqlConnectionStringParser;
use crate::dialect::SqlxMySqlDriverDialect;
use crate::query_executor::sqlx_wrapper_error;
use aws_advanced_rust_wrapper_core::db_method::{self, DBMethod};
use aws_advanced_rust_wrapper_core::{
    ClientWrapper, Error, FullServiceContainer, TransactionState, run_execute,
};
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use sqlx::mysql::{
    MySqlConnection, MySqlQueryResult, MySqlRow, MySqlStatement, MySqlTransactionManager,
    MySqlTypeInfo,
};
use sqlx::{Connection, Describe, Either, Error as SqlxError, Executor, MySql, SqlStr};
use sqlx_core::transaction::TransactionManager;

fn tx_unknown_error() -> Error {
    Error::Failover(
        aws_advanced_rust_wrapper_core::failover_error::FailoverError::TransactionStateUnknown {
            cause: "transaction state is unknown due to failover/disconnect".into(),
        },
    )
}

fn tx_not_active_error() -> Error {
    Error::configuration("transaction is not active")
}

/// Commits the open transaction. sqlx only sends COMMIT for a transaction it
/// opened itself; one opened with raw `BEGIN` / `START TRANSACTION` leaves its
/// depth at 0, so that case sends a raw COMMIT instead of silently doing
/// nothing.
async fn commit_transaction(conn: &mut MySqlConnection) -> Result<(), SqlxError> {
    if conn.is_in_transaction() {
        MySqlTransactionManager::commit(conn).await
    } else {
        conn.execute("COMMIT").await.map(|_| ())
    }
}

/// Why a statement cannot run in the transaction, or `None` if it can.
fn transaction_state_error(state: TransactionState) -> Option<Error> {
    match state {
        TransactionState::Active => None,
        TransactionState::Unknown => Some(tx_unknown_error()),
        TransactionState::None => Some(tx_not_active_error()),
    }
}

#[derive(Debug)]
pub struct AwsMySqlTransaction<'a> {
    pub(crate) container:
        &'a FullServiceContainer<SqlxMySqlDriverDialect, SqlxMySqlConnectionStringParser>,
}

impl<'a> AwsMySqlTransaction<'a> {
    /// Commits the transaction. Fails with "transaction is not active" instead
    /// of reporting success when there is no open transaction to commit, for
    /// example after a raw `ROLLBACK` run through the guard or after failover
    /// replaced the connection.
    pub fn commit(self) -> BoxFuture<'a, Result<(), SqlxError>> {
        Box::pin(async move {
            // Move the guard into the future. Capturing only `self.container`
            // would drop the guard when this function returns, and its `Drop`
            // would roll the transaction back before COMMIT runs.
            let this = self;
            let ctx = this.container.pipeline_context();
            run_execute(
                this.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::COMMIT, false, false, false, false),
                |mut w| async move {
                    if let Some(e) = transaction_state_error(w.transaction_state()) {
                        return (w, Err(e));
                    }
                    let r = commit_transaction(w.inner_mut())
                        .await
                        .map_err(sqlx_wrapper_error);
                    (w, r)
                },
            )
            .await
            .map_err(wrapper_error_to_sqlx)
        })
    }

    pub fn rollback(self) -> BoxFuture<'a, Result<(), SqlxError>> {
        Box::pin(async move {
            // Move the guard into the future (see `commit`).
            let this = self;
            let ctx = this.container.pipeline_context();
            run_execute(
                this.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::ROLLBACK, false, false, false, false),
                |mut w| async move {
                    if w.transaction_state() == TransactionState::Unknown {
                        return (w, Err(tx_unknown_error()));
                    }
                    if w.transaction_state() != TransactionState::Active {
                        return (w, Ok(()));
                    }
                    let r = w.rollback().await;
                    (w, r)
                },
            )
            .await
            .map_err(wrapper_error_to_sqlx)
        })
    }
}

impl<'a> Drop for AwsMySqlTransaction<'a> {
    /// Queues a rollback that sqlx sends before the next use of the connection.
    /// This also runs when the transaction was ended by a statement run through
    /// the guard (a raw `COMMIT`), so sqlx's own transaction depth goes back to
    /// 0; otherwise the next `begin` would issue a SAVEPOINT outside any
    /// transaction.
    fn drop(&mut self) {
        self.container
            .plugin_service()
            .with_client_wrapper_mut(|w| {
                if w.transaction_state() == TransactionState::Active
                    || w.inner_mut().is_in_transaction()
                {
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
    ) -> BoxStream<'e, Result<Either<MySqlQueryResult, MySqlRow>, SqlxError>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, MySql>,
    {
        let this = self;
        let split = split_query(query);
        Box::pin(async_stream::stream! {
            let (sql, forwarded) = match split {
                Ok(parts) => parts,
                Err(e) => {
                    yield Err(e);
                    return;
                }
            };
            // Contract: attach the query's SQL (raw or statement-backed, via
            // Execute::sql()) so plugins can read it through ctx.sql.
            // Exercised by the sqlx connectivity integration tests.
            let ctx = this.container.pipeline_context().with_sql(sql.as_str());
            let collected = run_execute(
                    this.container.plugins(),
                    &ctx,
                    &DBMethod::new(db_method::FETCH_MANY, false, false, false, false),
                    |mut w| async move {
                        if let Some(e) = transaction_state_error(w.transaction_state()) { return (w, Err(e)); }
                        let r = {
                            use futures_util::TryStreamExt;
                            match forwarded {
                                ForwardedQuery::Prepared(q) => {
                                    w.inner_mut().fetch_many(q).try_collect::<Vec<_>>().await
                                }
                                ForwardedQuery::Simple(q) => {
                                    w.inner_mut().fetch_many(q).try_collect::<Vec<_>>().await
                                }
                            }
                            .map_err(sqlx_wrapper_error)
                        };
                        (w, r)
                    },
                )
                .await;
            match collected {
                Ok(vec) => { for item in vec { yield Ok(item); } }
                Err(e) => yield Err(wrapper_error_to_sqlx(e)),
            }
        })
    }

    fn fetch_optional<'e, 'q, E>(
        self,
        query: E,
    ) -> BoxFuture<'e, Result<Option<MySqlRow>, SqlxError>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, MySql>,
    {
        let this = self;
        let split = split_query(query);
        Box::pin(async move {
            let (sql, forwarded) = split?;
            // Contract: attach the query's SQL (raw or statement-backed, via
            // Execute::sql()) so plugins can read it through ctx.sql.
            // Exercised by the sqlx connectivity integration tests.
            let ctx = this.container.pipeline_context().with_sql(sql.as_str());
            run_execute(
                this.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::FETCH_OPTIONAL, false, false, false, false),
                |mut w| async move {
                    if let Some(e) = transaction_state_error(w.transaction_state()) {
                        return (w, Err(e));
                    }
                    let r = match forwarded {
                        ForwardedQuery::Prepared(q) => w.inner_mut().fetch_optional(q).await,
                        ForwardedQuery::Simple(q) => w.inner_mut().fetch_optional(q).await,
                    }
                    .map_err(sqlx_wrapper_error);
                    (w, r)
                },
            )
            .await
            .map_err(wrapper_error_to_sqlx)
        })
    }

    fn prepare_with<'e>(
        self,
        sql: SqlStr,
        parameters: &'e [MySqlTypeInfo],
    ) -> BoxFuture<'e, Result<MySqlStatement, SqlxError>>
    where
        'c: 'e,
    {
        let this = self;
        // The context borrows its SQL, so it needs an owner that outlives the
        // call while `sql` itself moves into it.
        let sql_text = sql.clone();
        Box::pin(async move {
            let ctx = this
                .container
                .pipeline_context()
                .with_sql(sql_text.as_str());
            run_execute(
                this.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::PREPARE, false, false, false, false),
                |mut w| async move {
                    if let Some(e) = transaction_state_error(w.transaction_state()) {
                        return (w, Err(e));
                    }
                    let r = w
                        .inner_mut()
                        .prepare_with(sql, parameters)
                        .await
                        .map_err(sqlx_wrapper_error);
                    (w, r)
                },
            )
            .await
            .map_err(wrapper_error_to_sqlx)
        })
    }

    fn describe<'e>(self, sql: SqlStr) -> BoxFuture<'e, Result<Describe<MySql>, SqlxError>>
    where
        'c: 'e,
    {
        let this = self;
        let sql_text = sql.clone();
        Box::pin(async move {
            let ctx = this
                .container
                .pipeline_context()
                .with_sql(sql_text.as_str());
            run_execute(
                this.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::DESCRIBE, false, false, false, false),
                |mut w| async move {
                    if let Some(e) = transaction_state_error(w.transaction_state()) {
                        return (w, Err(e));
                    }
                    let r = w
                        .inner_mut()
                        .describe(sql)
                        .await
                        .map_err(sqlx_wrapper_error);
                    (w, r)
                },
            )
            .await
            .map_err(wrapper_error_to_sqlx)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_advanced_rust_wrapper_core::failover_error::FailoverError;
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
            Error::Failover(FailoverError::TransactionStateUnknown { cause }) => {
                assert!(!cause.to_string().is_empty());
            }
            other => panic!("expected TransactionStateUnknown, got: {:?}", other),
        }
    }

    #[rstest]
    fn tx_unknown_error_cause_mentions_failover_or_disconnect() {
        let err = tx_unknown_error();
        match err {
            Error::Failover(FailoverError::TransactionStateUnknown { cause, .. }) => {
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

    // =========================================================================
    // Verify error types are distinct
    // =========================================================================

    #[rstest]
    fn unknown_and_not_active_produce_different_variants() {
        let unknown_err = tx_unknown_error();
        let not_active_err = tx_not_active_error();

        assert!(matches!(unknown_err, Error::Failover(_)));
        assert!(matches!(not_active_err, Error::Configuration(_)));
    }
}
