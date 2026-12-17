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

//! Connection types for AWS RDS PostgreSQL.
//!
//! AwsPgConnection only calls the open pipeline; the dialect's `create_client_wrapper`
//! opens the underlying connection during wrapper construction.

use crate::connection_props::SqlxPgConnectionStringParser;
use crate::dialect::SqlxPgDriverDialect;
use crate::query_executor::sqlx_wrapper_error;
use aws_advanced_rust_wrapper_core::App;
use aws_advanced_rust_wrapper_core::connection_lifetime_error::ConnectionLifetimeError;
use aws_advanced_rust_wrapper_core::connection_props::redact_connection_url;
use aws_advanced_rust_wrapper_core::db_method::{self, DBMethod};
use aws_advanced_rust_wrapper_core::failover_error::FailoverError;
use aws_advanced_rust_wrapper_core::{
    ClientWrapper, Error, FullServiceContainer, TransactionState,
    create_standard_service_container, does_open_transaction, run_execute, run_execute_closing,
};
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use sqlx::postgres::{
    PgArguments, PgConnectOptions, PgQueryResult, PgRow, PgStatement, PgTypeInfo,
};
use sqlx::query::Query;
use sqlx::{
    AssertSqlSafe, ConnectOptions, Connection, Describe, Either, Error as SqlxError, Execute,
    Executor, Postgres, RawSql, SqlStr,
};
use std::borrow::Cow;

mod transaction;
pub use transaction::AwsPgTransaction;

/// Convert an Error back to sqlx::Error at the Executor trait boundary.
///
/// The plugin chain operates on `Error` (driver-agnostic) so that plugins
/// like failover can classify errors via `ErrorInfo` without driver-specific types.
/// However, sqlx's `Executor` trait requires `Result<T, sqlx::Error>` at the public
/// API boundary. This function recovers the original `sqlx::Error` from the boxed
/// source inside `DriverError` via downcast — this is safe because we know the sqlx
/// crate is the one that boxed it in the first place (via `sqlx_wrapper_error`).
///
/// A `Failover` error is boxed into `SqlxError::AnyDriverError` so callers can
/// recover the typed `FailoverError` with [`as_failover_error`] instead of
/// matching on the formatted message. Other non-driver errors fall back to
/// `SqlxError::Protocol`.
pub(crate) fn wrapper_error_to_sqlx(e: Error) -> sqlx::Error {
    match e {
        Error::Driver(de) => match de.source.downcast::<sqlx::Error>() {
            Ok(sqlx_err) => *sqlx_err,
            Err(other) => SqlxError::Protocol(other.to_string()),
        },
        Error::Failover(fe) => SqlxError::AnyDriverError(Box::new(fe)),
        Error::ConnectionLifetime(le) => SqlxError::AnyDriverError(Box::new(le)),
        other => SqlxError::Protocol(other.to_string()),
    }
}

/// Recovers the typed [`FailoverError`] from a `sqlx::Error` produced by this
/// wrapper, if the error was a failover outcome.
///
/// The failover plugin reports outcomes as a structured `FailoverError`; at the
/// sqlx boundary it is carried as the `#[source]` of `SqlxError::AnyDriverError`.
/// This looks through the error's source chain and downcasts, so callers can
/// branch on `Success` / `TransactionStateUnknown` / `Failed` without inspecting
/// error message strings.
pub fn as_failover_error(e: &sqlx::Error) -> Option<&FailoverError> {
    std::error::Error::source(e).and_then(|s| s.downcast_ref::<FailoverError>())
}

/// Recovers the typed [`ConnectionLifetimeError`] from a `sqlx::Error` produced by
/// this wrapper, if the connection lifetime plugin closed or replaced the
/// connection instead of running the operation.
///
/// Branch on it to tell a replaced connection (`Success`, retry the operation)
/// from a closed one that must be discarded (`Expired`) and a failed reconnect
/// (`Failed`), where the expired connection is kept and the next call retries
/// the reconnect.
pub fn as_connection_lifetime_error(e: &sqlx::Error) -> Option<&ConnectionLifetimeError> {
    std::error::Error::source(e).and_then(|s| s.downcast_ref::<ConnectionLifetimeError>())
}

/// A PostgreSQL connection wrapper (AwsWrapperConnection-style).
/// Owns a FullServiceContainer that holds the plugin manager and plugin service.
#[derive(Debug)]
pub struct AwsPgConnection {
    container: FullServiceContainer<SqlxPgDriverDialect, SqlxPgConnectionStringParser>,
}

impl AwsPgConnection {
    /// Open a connection using the shared `App` for cluster-scoped services,
    /// applying the profile named by `wrapper_profile_name` in the URL, if any.
    pub fn connect<'a>(
        app: &'a App<SqlxPgDriverDialect>,
        url: &'a str,
    ) -> BoxFuture<'a, Result<Self, sqlx::Error>> {
        Self::open(app, url, None)
    }

    /// Open a connection using the shared `App`, applying the registered
    /// configuration profile `profile_name`. An unregistered profile name is a
    /// configuration error.
    pub fn connect_with_profile<'a>(
        app: &'a App<SqlxPgDriverDialect>,
        url: &'a str,
        profile_name: &'a str,
    ) -> BoxFuture<'a, Result<Self, sqlx::Error>> {
        Self::open(app, url, Some(profile_name))
    }

    fn open<'a>(
        app: &'a App<SqlxPgDriverDialect>,
        url: &'a str,
        profile_name: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Self, sqlx::Error>> {
        Box::pin(async move {
            // Redacted: the URL carries the database password, and with an
            // authentication plugin it carries a generated token or a federated
            // Identity Provider password.
            log::debug!(
                "[AwsPgConnection] connect() called with url={}",
                redact_connection_url(url)
            );
            let parser = SqlxPgConnectionStringParser;
            let configuration_profile = app
                .resolve_profile_for(profile_name, &parser, url)
                .map_err(|e| sqlx::Error::Configuration(e.to_string().into()))?;
            let container = create_standard_service_container(
                SqlxPgDriverDialect,
                parser,
                url,
                app,
                configuration_profile,
            )
            .await
            .map_err(|e| sqlx::Error::Configuration(e.to_string().into()))?;

            log::debug!("[AwsPgConnection] connect() completed successfully");
            Ok(Self { container })
        })
    }

    /// Open a connection from `PgConnectOptions`, applying the default
    /// configuration (no named profile).
    pub fn connect_with<'a>(
        app: &'a App<SqlxPgDriverDialect>,
        options: &'a PgConnectOptions,
    ) -> BoxFuture<'a, Result<Self, sqlx::Error>> {
        Box::pin(async move {
            let url = options.to_url_lossy().to_string();
            Self::open(app, &url, None).await
        })
    }

    /// Open a connection from `PgConnectOptions`, applying the registered
    /// configuration profile `profile_name`. An unregistered profile name is a
    /// configuration error.
    pub fn connect_with_profile_options<'a>(
        app: &'a App<SqlxPgDriverDialect>,
        options: &'a PgConnectOptions,
        profile_name: &'a str,
    ) -> BoxFuture<'a, Result<Self, sqlx::Error>> {
        Box::pin(async move {
            let url = options.to_url_lossy().to_string();
            Self::open(app, &url, Some(profile_name)).await
        })
    }

    pub fn container(
        &self,
    ) -> &FullServiceContainer<SqlxPgDriverDialect, SqlxPgConnectionStringParser> {
        &self.container
    }

    /// Whether a transaction may be open on this connection. True when the
    /// wrapper tracks one as active, when its outcome is unknown after a
    /// failover, or when the state cannot be read (a cancelled query dropped
    /// the underlying connection).
    ///
    /// Raw-SQL tracking only inspects the first statement of each call, so a
    /// transaction opened by a later statement in a multi-statement string is
    /// not seen.
    pub fn in_transaction(&self) -> bool {
        self.container
            .plugin_service()
            .with_client_wrapper_mut(|w| w.transaction_state() != TransactionState::None)
            .unwrap_or(true)
    }

    /// Opens a transaction and returns a guard for it.
    ///
    /// Refuses when a transaction is already open, or when a failover left the
    /// last one's outcome unknown. A second `BEGIN` opens nothing on the server,
    /// so the guard would govern the transaction that was already running.
    pub fn begin<'a>(&'a mut self) -> BoxFuture<'a, Result<AwsPgTransaction<'a>, SqlxError>> {
        Box::pin(async move {
            log::debug!("[AwsPgConnection] begin() called");
            check_no_open_transaction(self.container.plugin_service().transaction_state())?;
            let ctx = self.container.pipeline_context();
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::BEGIN, false, false, false, false),
                |mut w| async move {
                    let r = w
                        .inner_mut()
                        .execute("BEGIN")
                        .await
                        .map(|_| ())
                        .map_err(sqlx_wrapper_error);
                    (w, r)
                },
            )
            .await
            .map_err(wrapper_error_to_sqlx)?;

            log::debug!("[AwsPgConnection] begin() completed");
            Ok(AwsPgTransaction {
                container: &self.container,
            })
        })
    }

    /// Begin a transaction using a caller-supplied `BEGIN` statement, for an
    /// isolation level, read-only mode, or deferrable mode.
    ///
    /// Fails before it sends anything if `statement` does not open a transaction,
    /// if this connection already has one open, or if a failover left the last
    /// one's outcome unknown. A statement that opens a transaction but is
    /// rejected by the server reports that server error.
    ///
    /// ```no_run
    /// # use aws_advanced_rust_wrapper_sqlx_postgres::{App, AwsPgConnection, SqlxPgDriverDialect};
    /// # async fn example(app: &App<SqlxPgDriverDialect>, url: &str) -> Result<(), sqlx::Error> {
    /// # let mut conn = AwsPgConnection::connect(app, url).await?;
    /// let mut tx = conn.begin_with("BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    /// # tx.rollback().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn begin_with<'a>(
        &'a mut self,
        statement: impl Into<Cow<'static, str>>,
    ) -> BoxFuture<'a, Result<AwsPgTransaction<'a>, SqlxError>> {
        // Converted before the future so the closure captures an owned, 'static
        // value and needs no extra bounds on the generic.
        let statement = statement.into();
        Box::pin(async move {
            log::debug!("[AwsPgConnection] begin_with() called");
            // Checked before anything reaches the server. A statement that opens
            // nothing would still succeed, and the pipeline marks every `begin`
            // call as an opened transaction, so the wrapper would report a
            // transaction the server does not have.
            check_begins_transaction(&statement)?;
            check_no_open_transaction(self.container.plugin_service().transaction_state())?;
            let ctx = self.container.pipeline_context().with_sql(&statement);
            let call_statement = statement.clone();
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::BEGIN, false, false, false, false),
                |mut w| async move {
                    let r = w
                        .inner_mut()
                        .execute(AssertSqlSafe(call_statement))
                        .await
                        .map(|_| ())
                        .map_err(sqlx_wrapper_error);
                    (w, r)
                },
            )
            .await
            .map_err(wrapper_error_to_sqlx)?;

            log::debug!("[AwsPgConnection] begin_with() completed");
            Ok(AwsPgTransaction {
                container: &self.container,
            })
        })
    }

    /// Check that the connection is still usable.
    ///
    /// Routed through the plugin chain like any other call, so a probe that
    /// fails on a broken connection lets failover replace it instead of only
    /// reporting the failure.
    pub fn ping<'a>(&'a mut self) -> BoxFuture<'a, Result<(), SqlxError>> {
        Box::pin(async move {
            let ctx = self.container.pipeline_context();
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::CONNECTION_PING, false, false, false, false),
                |mut w| async move {
                    let r = w.inner_mut().ping().await.map_err(sqlx_wrapper_error);
                    (w, r)
                },
            )
            .await
            .map_err(wrapper_error_to_sqlx)
        })
    }

    /// Close the connection, sending the protocol termination message so the
    /// server releases its backend immediately.
    ///
    /// Dropping the connection instead is safe but only closes the socket; the
    /// server then has to notice, which can take until a TCP keepalive expires.
    ///
    /// A connection supplied by a pool is returned to its pool rather than
    /// terminated: the pool owns it and expects it back.
    ///
    /// Succeeds with nothing to do when there is no connection to close: never
    /// installed, already disposed of by a plugin, or in use by another call.
    pub fn close(self) -> BoxFuture<'static, Result<(), SqlxError>> {
        Box::pin(async move {
            log::debug!("[AwsPgConnection] close() called");
            let service = self.container.plugin_service();
            // The pipeline reports an absent connection as an error, which is
            // right for a query and wrong here: a close with nothing to close
            // has succeeded.
            if !service.has_client_wrapper() {
                log::debug!("[AwsPgConnection] close() - no connection to close");
                return Ok(());
            }
            let ctx = self.container.pipeline_context();
            run_execute_closing(
                self.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::CONNECTION_CLOSE, false, false, false, false),
                |w| async move {
                    let (w, r) = w.close_connection().await;
                    // Record the reason whenever the connection was consumed,
                    // even if the termination message failed: it is gone either
                    // way, and later calls report why.
                    if w.is_none() {
                        service.request_dispose("connection closed by close()");
                    }
                    (w, r)
                },
            )
            .await
            .map_err(wrapper_error_to_sqlx)
        })
    }

    /// Drop every statement this connection has cached, closing them on the
    /// server as well.
    pub fn clear_cached_statements<'a>(&'a mut self) -> BoxFuture<'a, Result<(), SqlxError>> {
        Box::pin(async move {
            let ctx = self.container.pipeline_context();
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new(
                    db_method::CLEAR_CACHED_STATEMENTS,
                    false,
                    false,
                    false,
                    false,
                ),
                |mut w| async move {
                    let r = w
                        .inner_mut()
                        .clear_cached_statements()
                        .await
                        .map_err(sqlx_wrapper_error);
                    (w, r)
                },
            )
            .await
            .map_err(wrapper_error_to_sqlx)
        })
    }

    /// How many statements the connection currently has cached. Reports 0 when
    /// the connection is not there to ask: none installed, or one in flight.
    pub fn cached_statements_size(&self) -> usize {
        self.container
            .plugin_service()
            .with_client_wrapper_mut(|w| w.inner_mut().cached_statements_size())
            .unwrap_or(0)
    }

    /// Release buffer capacity the connection grew for an earlier large query.
    /// A no-op when the connection is not there to ask: none installed, or one
    /// in flight.
    pub fn shrink_buffers(&mut self) {
        let _ = self
            .container
            .plugin_service()
            .with_client_wrapper_mut(|w| w.inner_mut().shrink_buffers());
    }

    /// Whether a transaction is open on this connection.
    ///
    /// Reads the wrapper's tracked state, not the driver's depth counter, so a
    /// connection replaced by a failover is not reported as still carrying the
    /// transaction it lost. A `false` means "not open" or "no longer knowable" —
    /// [`AwsPgTransaction::commit`] separates those; this does not.
    pub fn is_in_transaction(&self) -> bool {
        self.container.plugin_service().transaction_state() == TransactionState::Active
    }
}

/// Rejects a `begin` call on a connection that cannot start a transaction.
///
/// `Active` means one is open already, and the wrapper cannot nest. `Unknown`
/// means a failover left the last transaction's outcome unresolved, and a new
/// transaction would replace that answer with one the caller never saw.
fn check_no_open_transaction(state: TransactionState) -> Result<(), SqlxError> {
    match state {
        TransactionState::None => Ok(()),
        TransactionState::Active => Err(wrapper_error_to_sqlx(Error::configuration(
            "a transaction is already open on this connection",
        ))),
        TransactionState::Unknown => Err(wrapper_error_to_sqlx(transaction::tx_unknown_error())),
    }
}

/// Rejects a `begin_with` statement that does not open a transaction.
///
/// `BEGIN` and `START TRANSACTION` are the forms that open one. The check reuses
/// the analyzer the pipeline already trusts to decide the same question, and it
/// runs before any SQL is sent.
fn check_begins_transaction(statement: &str) -> Result<(), SqlxError> {
    let opens = does_open_transaction(
        db_method::EXECUTE,
        Some(statement),
        true,
        &[DBMethod::new(
            db_method::EXECUTE,
            false,
            false,
            false,
            false,
        )],
        &[],
    );
    if opens {
        return Ok(());
    }
    Err(wrapper_error_to_sqlx(Error::configuration(format!(
        "begin_with needs a statement that opens a transaction, such as BEGIN or \
         START TRANSACTION, but got: {statement}"
    ))))
}

/// A query rebuilt so the pipeline can forward it after reading its SQL text.
pub(crate) enum ForwardedQuery {
    /// The caller bound arguments, so the prepared path is kept.
    Prepared(Query<'static, Postgres, PgArguments>),
    /// No arguments asks for the simple protocol, which also accepts several
    /// statements in one string. A prepared rebuild would change both, so this
    /// arm stays unprepared.
    Simple(RawSql),
}

/// Split a query into its SQL text and an equivalent forwardable query.
///
/// `Execute::sql` consumes the value, so one query cannot both report its text
/// to the plugin context and still run. A query carrying a cached statement
/// rebuilds from that statement's SQL and so goes through the connection's
/// statement cache instead of the reference it arrived with.
pub(crate) fn split_query<'q, E>(query: E) -> Result<(SqlStr, ForwardedQuery), SqlxError>
where
    E: Execute<'q, Postgres>,
{
    let mut query = query;
    let arguments = query.take_arguments().map_err(SqlxError::Encode)?;
    let persistent = query.persistent();
    // Last, because it consumes the query.
    let sql = query.sql();
    let forwarded = match arguments {
        Some(arguments) => ForwardedQuery::Prepared(
            sqlx::query_with(sql.clone(), arguments).persistent(persistent),
        ),
        None => ForwardedQuery::Simple(sqlx::raw_sql(sql.clone())),
    };
    Ok((sql, forwarded))
}

impl<'c> Executor<'c> for &'c mut AwsPgConnection {
    type Database = Postgres;

    /// Reads every row inside one protected call, so the stream handed back is
    /// already filled. `.fetch()` and `.execute_many()` are built on this and
    /// therefore do not stream; see the crate-level docs on buffering.
    fn fetch_many<'e, 'q, E>(
        self,
        query: E,
    ) -> BoxStream<'e, Result<Either<PgQueryResult, PgRow>, SqlxError>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, Postgres>,
    {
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
            let ctx = self.container.pipeline_context().with_sql(sql.as_str());
            let collected = run_execute(
                    self.container.plugins(),
                    &ctx,
                    &DBMethod::new(db_method::FETCH_MANY, false, false, false, false),
                    |mut w| async move {
                        use futures_util::TryStreamExt;
                        let r = match forwarded {
                            ForwardedQuery::Prepared(q) => {
                                w.inner_mut().fetch_many(q).try_collect::<Vec<_>>().await
                            }
                            ForwardedQuery::Simple(q) => {
                                w.inner_mut().fetch_many(q).try_collect::<Vec<_>>().await
                            }
                        }
                        .map_err(sqlx_wrapper_error);
                        (w, r)
                    },
                )
                .await;

            match collected {
                Ok(vec) => {
                    for item in vec {
                        yield Ok(item);
                    }
                }
                Err(e) => yield Err(wrapper_error_to_sqlx(e)),
            }
        })
    }

    fn fetch_optional<'e, 'q, E>(self, query: E) -> BoxFuture<'e, Result<Option<PgRow>, SqlxError>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, Postgres>,
    {
        let split = split_query(query);
        Box::pin(async move {
            let (sql, forwarded) = split?;
            // Contract: attach the query's SQL (raw or statement-backed, via
            // Execute::sql()) so plugins can read it through ctx.sql.
            // Exercised by the sqlx connectivity integration tests.
            let ctx = self.container.pipeline_context().with_sql(sql.as_str());
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::FETCH_OPTIONAL, false, false, false, false),
                |mut w| async move {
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
        parameters: &'e [PgTypeInfo],
    ) -> BoxFuture<'e, Result<PgStatement, SqlxError>>
    where
        'c: 'e,
    {
        // The context borrows its SQL, so it needs an owner that outlives the
        // call while `sql` itself moves into it.
        let sql_text = sql.clone();
        Box::pin(async move {
            let ctx = self
                .container
                .pipeline_context()
                .with_sql(sql_text.as_str());
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::PREPARE, false, false, false, false),
                |mut w| async move {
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

    fn describe<'e>(self, sql: SqlStr) -> BoxFuture<'e, Result<Describe<Postgres>, SqlxError>>
    where
        'c: 'e,
    {
        let sql_text = sql.clone();
        Box::pin(async move {
            let ctx = self
                .container
                .pipeline_context()
                .with_sql(sql_text.as_str());
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::DESCRIBE, false, false, false, false),
                |mut w| async move {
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
    use aws_advanced_rust_wrapper_core::Error;
    use aws_advanced_rust_wrapper_core::errors::{DriverError, ErrorInfo};
    use aws_advanced_rust_wrapper_core::failover_error::FailoverError;
    use rstest::*;

    // =========================================================================
    // check_begins_transaction — the guard in front of begin_with
    // =========================================================================

    #[rstest]
    #[case::plain("BEGIN")]
    #[case::isolation_level("BEGIN ISOLATION LEVEL SERIALIZABLE")]
    #[case::read_only("BEGIN READ ONLY")]
    #[case::deferrable("BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE")]
    #[case::start_transaction("START TRANSACTION")]
    #[case::lowercase("begin")]
    #[case::mixed_case_and_padding("  bEgIn Read Only  ")]
    fn check_begins_transaction_accepts_a_statement_that_opens_one(#[case] statement: &str) {
        assert!(check_begins_transaction(statement).is_ok());
    }

    #[rstest]
    #[case::select("SELECT 1")]
    #[case::empty("")]
    #[case::whitespace("   ")]
    #[case::commit("COMMIT")]
    #[case::savepoint("SAVEPOINT sp1")]
    #[case::set("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")]
    fn check_begins_transaction_rejects_a_statement_that_opens_nothing(#[case] statement: &str) {
        assert!(check_begins_transaction(statement).is_err());
    }

    // The caller passed the statement, so the message repeats it. Without it the
    // report names no statement and the caller cannot tell which call failed.
    #[rstest]
    fn check_begins_transaction_names_the_rejected_statement() {
        let err = check_begins_transaction("SELECT 1").expect_err("must reject");
        let message = err.to_string();
        assert!(message.contains("SELECT 1"), "{message}");
        assert!(message.contains("BEGIN"), "{message}");
    }

    // =========================================================================
    // check_no_open_transaction — the guard in front of begin and begin_with
    // =========================================================================

    #[test]
    fn check_no_open_transaction_accepts_a_connection_with_no_transaction() {
        assert!(check_no_open_transaction(TransactionState::None).is_ok());
    }

    #[test]
    fn check_no_open_transaction_rejects_an_open_transaction() {
        let err = check_no_open_transaction(TransactionState::Active).expect_err("must reject");
        let message = err.to_string();
        assert!(message.contains("already open"), "{message}");
    }

    // Reported as the typed failover outcome, not as a configuration error, so a
    // caller can branch on it instead of reading the message.
    #[test]
    fn check_no_open_transaction_rejects_unknown_as_a_failover_outcome() {
        let err = check_no_open_transaction(TransactionState::Unknown).expect_err("must reject");
        assert!(
            matches!(
                as_failover_error(&err),
                Some(FailoverError::TransactionStateUnknown { .. })
            ),
            "{err}"
        );
    }

    // =========================================================================
    // wrapper_error_to_sqlx — Driver variant (downcast succeeds)
    // =========================================================================

    #[rstest]
    fn wrapper_error_to_sqlx_recovers_original_sqlx_error() {
        let original = sqlx::Error::RowNotFound;
        let plugin_err = Error::Driver(DriverError::without_info(original));

        let recovered = wrapper_error_to_sqlx(plugin_err);
        assert!(matches!(recovered, sqlx::Error::RowNotFound));
    }

    #[rstest]
    fn wrapper_error_to_sqlx_recovers_configuration_error() {
        let original = sqlx::Error::Configuration("bad config".into());
        let plugin_err = Error::Driver(DriverError::without_info(original));

        let recovered = wrapper_error_to_sqlx(plugin_err);
        assert!(matches!(recovered, sqlx::Error::Configuration(_)));
    }

    // =========================================================================
    // wrapper_error_to_sqlx — Driver variant (downcast fails: non-sqlx source)
    // =========================================================================

    #[rstest]
    fn wrapper_error_to_sqlx_falls_back_to_protocol_for_non_sqlx_driver_error() {
        let io_err = std::io::Error::new(std::io::ErrorKind::BrokenPipe, "pipe broke");
        let plugin_err = Error::Driver(DriverError::without_info(io_err));

        let recovered = wrapper_error_to_sqlx(plugin_err);
        match recovered {
            sqlx::Error::Protocol(msg) => assert!(msg.contains("pipe broke")),
            other => panic!("expected Protocol, got: {:?}", other),
        }
    }

    // =========================================================================
    // wrapper_error_to_sqlx — non-Driver variants
    // =========================================================================

    #[rstest]
    fn wrapper_error_to_sqlx_configuration_becomes_protocol() {
        let plugin_err = Error::Configuration("something went wrong".into());

        let recovered = wrapper_error_to_sqlx(plugin_err);
        match recovered {
            sqlx::Error::Protocol(msg) => assert!(msg.contains("something went wrong")),
            other => panic!("expected Protocol, got: {:?}", other),
        }
    }

    #[rstest]
    fn wrapper_error_to_sqlx_failover_is_recoverable() {
        let plugin_err = Error::Failover(FailoverError::TransactionStateUnknown {
            cause: "connection reset".into(),
        });

        // A failover outcome is boxed into AnyDriverError so the typed
        // FailoverError can be recovered at the sqlx boundary.
        let recovered = wrapper_error_to_sqlx(plugin_err);
        let failover = as_failover_error(&recovered).expect("expected a recoverable FailoverError");
        assert!(matches!(
            failover,
            FailoverError::TransactionStateUnknown { .. }
        ));
    }

    #[rstest]
    #[case(ConnectionLifetimeError::Expired)]
    #[case(ConnectionLifetimeError::Success)]
    #[case(ConnectionLifetimeError::Failed { cause: "x".into() })]
    fn wrapper_error_to_sqlx_connection_lifetime_is_recoverable(
        #[case] le: ConnectionLifetimeError,
    ) {
        let expected = std::mem::discriminant(&le);
        let recovered = wrapper_error_to_sqlx(Error::ConnectionLifetime(le));
        let got = as_connection_lifetime_error(&recovered)
            .expect("expected a recoverable ConnectionLifetimeError");
        assert_eq!(std::mem::discriminant(got), expected);
        assert!(as_failover_error(&recovered).is_none());
    }

    // =========================================================================
    // wrapper_error_to_sqlx — preserves ErrorInfo through roundtrip
    // =========================================================================

    #[rstest]
    fn wrapper_error_to_sqlx_with_error_info_still_recovers() {
        let original = sqlx::Error::PoolTimedOut;
        let info = ErrorInfo {
            sql_state: Some("08001".into()),
            error_code: Some(1234),
        };
        let plugin_err = Error::Driver(DriverError::new(original, info));

        let recovered = wrapper_error_to_sqlx(plugin_err);
        assert!(matches!(recovered, sqlx::Error::PoolTimedOut));
    }

    // =========================================================================
    // connect() — error paths (no real DB required)
    // =========================================================================

    #[rstest]
    #[case::completely_invalid("not a url at all")]
    #[case::missing_scheme("localhost:5432/mydb")]
    #[case::empty("")]
    #[tokio::test]
    async fn connect_rejects_invalid_url(#[case] url: &str) {
        let app = App::new();
        let result = AwsPgConnection::connect(&app, url).await;
        assert!(result.is_err());
    }

    #[rstest]
    #[tokio::test]
    async fn connect_fails_on_unreachable_host() {
        // RFC 5737 TEST-NET address — guaranteed non-routable, should fail quickly
        let app = App::new();
        let result = AwsPgConnection::connect(&app, "postgres://user:pass@192.0.2.1:5432/db").await;
        assert!(result.is_err());
    }

    #[rstest]
    #[tokio::test]
    async fn connect_fails_on_refused_port() {
        // localhost on a port that almost certainly has nothing listening
        let app = App::new();
        let result =
            AwsPgConnection::connect(&app, "postgres://user:pass@127.0.0.1:19999/db").await;
        assert!(result.is_err());
    }

    // =========================================================================
    // connect_with() — error paths
    // =========================================================================

    #[rstest]
    #[tokio::test]
    async fn connect_with_fails_on_refused_port() {
        let options = PgConnectOptions::new()
            .host("127.0.0.1")
            .port(19999)
            .username("testuser")
            .database("testdb");
        let app = App::new();
        let result = AwsPgConnection::connect_with(&app, &options).await;
        assert!(result.is_err());
    }
}
