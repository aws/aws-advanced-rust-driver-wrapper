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

//! Connection types for AWS RDS MySql.
//!
//! AwsMySqlConnection only calls the open pipeline; the dialect's `create_client_wrapper`
//! opens the underlying connection during wrapper construction.

use crate::connection_props::SqlxMySqlConnectionStringParser;
use crate::dialect::SqlxMySqlDriverDialect;
use crate::query_executor::sqlx_plugin_error;
use aws_advanced_rust_driver_wrapper_core::App;
use aws_advanced_rust_driver_wrapper_core::connection_props::redact_connection_url;
use aws_advanced_rust_driver_wrapper_core::db_method::{self, DBMethod};
use aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, FullServiceContainer, PluginError, TransactionState, run_execute,
    service_utility,
};
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use sqlx::mysql::{
    MySqlConnectOptions, MySqlQueryResult, MySqlRow, MySqlStatement, MySqlTransactionManager,
    MySqlTypeInfo,
};
use sqlx::{ConnectOptions, Describe, Either, Error, Executor, MySql, TransactionManager};

mod transaction;
use transaction::AwsMySqlTransaction;

/// Convert a PluginError back to sqlx::Error at the Executor trait boundary.
///
/// The plugin chain operates on `PluginError` (driver-agnostic) so that plugins
/// like failover can classify errors via `ErrorInfo` without driver-specific types.
/// However, sqlx's `Executor` trait requires `Result<T, sqlx::Error>` at the public
/// API boundary. This function recovers the original `sqlx::Error` from the boxed
/// source inside `DriverError` via downcast — this is safe because we know the sqlx
/// crate is the one that boxed it in the first place (via `sqlx_plugin_error`).
/// A failover outcome is boxed into `Error::AnyDriverError` so callers can
/// recover the typed `FailoverError` with [`as_failover_error`] instead of
/// matching on the formatted message. Other non-driver errors fall back to
/// `Error::Protocol`.
pub(crate) fn plugin_error_to_sqlx(e: PluginError) -> sqlx::Error {
    match e {
        PluginError::Driver(de) => match de.source.downcast::<sqlx::Error>() {
            Ok(sqlx_err) => *sqlx_err,
            Err(other) => Error::Protocol(other.to_string()),
        },
        PluginError::Failover(fe) => Error::AnyDriverError(Box::new(fe)),
        other => Error::Protocol(other.to_string()),
    }
}

/// Recovers the typed [`FailoverError`] from a `sqlx::Error` produced by this
/// wrapper, if the error was a failover outcome.
///
/// The failover plugin reports outcomes as a structured `FailoverError`; at the
/// sqlx boundary it is carried as the `#[source]` of `Error::AnyDriverError`.
/// Without this, a consumer's only option is matching message text defined in
/// another crate, because `Error::Protocol` carries a `String` and no source.
pub fn as_failover_error(e: &sqlx::Error) -> Option<&FailoverError> {
    std::error::Error::source(e).and_then(|s| s.downcast_ref::<FailoverError>())
}

/// A MySql connection wrapper (AwsWrapperConnection-style).
/// Owns a FullServiceContainer that holds the plugin manager and plugin service.
#[derive(Debug)]
pub struct AwsMySqlConnection {
    container: FullServiceContainer<SqlxMySqlDriverDialect, SqlxMySqlConnectionStringParser>,
}

impl AwsMySqlConnection {
    /// Open a connection using the shared `App` for cluster-scoped services,
    /// applying the profile named by `wrapperProfileName` in the URL, if any.
    /// An unregistered profile name is a configuration error.
    ///
    /// The `App` reference must outlive the returned future.
    pub fn connect<'a>(
        app: &'a App<SqlxMySqlDriverDialect>,
        url: &'a str,
    ) -> BoxFuture<'a, Result<Self, sqlx::Error>> {
        Self::open(app, url, None)
    }

    /// Open a connection using the shared `App`, applying the registered
    /// configuration profile `profile_name`. An unregistered profile name is a
    /// configuration error.
    ///
    /// The `App` reference must outlive the returned future.
    pub fn connect_with_profile<'a>(
        app: &'a App<SqlxMySqlDriverDialect>,
        url: &'a str,
        profile_name: &'a str,
    ) -> BoxFuture<'a, Result<Self, sqlx::Error>> {
        Self::open(app, url, Some(profile_name))
    }

    fn open<'a>(
        app: &'a App<SqlxMySqlDriverDialect>,
        url: &'a str,
        profile_name: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Self, sqlx::Error>> {
        Box::pin(async move {
            log::debug!(
                "[AwsMySqlConnection] connect() called with url={}",
                redact_connection_url(url)
            );
            let parser = SqlxMySqlConnectionStringParser;
            let core_services = app.core_services();
            let configuration_profile = app
                .resolve_profile_for(profile_name, &parser, url)
                .map_err(|e| sqlx::Error::Configuration(e.to_string().into()))?;
            let container = service_utility::create_standard_service_container(
                SqlxMySqlDriverDialect,
                parser,
                url,
                core_services,
                #[cfg(feature = "iam")]
                app.credentials_handler(),
                configuration_profile,
                app.connection_provider(),
            )
            .await
            .map_err(|e| sqlx::Error::Configuration(e.to_string().into()))?;

            log::debug!("[AwsMySqlConnection] connect() completed successfully");
            Ok(Self { container })
        })
    }

    /// Open a connection from `MySqlConnectOptions`, applying the default
    /// configuration (no named profile).
    pub fn connect_with<'a>(
        app: &'a App<SqlxMySqlDriverDialect>,
        options: &'a MySqlConnectOptions,
    ) -> BoxFuture<'a, Result<Self, sqlx::Error>> {
        Box::pin(async move {
            let url = options.to_url_lossy().to_string();
            Self::open(app, &url, None).await
        })
    }

    /// Open a connection from `MySqlConnectOptions`, applying the registered
    /// configuration profile `profile_name`. An unregistered profile name is a
    /// configuration error.
    pub fn connect_with_profile_options<'a>(
        app: &'a App<SqlxMySqlDriverDialect>,
        options: &'a MySqlConnectOptions,
        profile_name: &'a str,
    ) -> BoxFuture<'a, Result<Self, sqlx::Error>> {
        Box::pin(async move {
            let url = options.to_url_lossy().to_string();
            Self::open(app, &url, Some(profile_name)).await
        })
    }

    pub fn container(
        &self,
    ) -> &FullServiceContainer<SqlxMySqlDriverDialect, SqlxMySqlConnectionStringParser> {
        &self.container
    }

    /// Whether a transaction may be open on this connection. True when the
    /// wrapper tracks one as active, when its outcome is unknown after a
    /// failover, or when the state cannot be read (a cancelled query dropped
    /// the underlying connection).
    ///
    /// Raw-SQL tracking only inspects the first statement of each call and
    /// only recognizes autocommit changes written as `SET autocommit = ...`.
    /// Forms such as `SET SESSION autocommit = 0` or `SET @@autocommit = 0`
    /// disable autocommit on the server without the wrapper noticing, so later
    /// statements open a transaction this method does not report.
    pub fn in_transaction(&self) -> bool {
        self.container
            .plugin_service()
            .with_client_wrapper_mut(|w| w.transaction_state() != TransactionState::None)
            .unwrap_or(true)
    }

    pub fn begin<'a>(&'a mut self) -> BoxFuture<'a, Result<AwsMySqlTransaction<'a>, Error>> {
        Box::pin(async move {
            log::debug!("[AwsMySqlConnection] begin() called");
            let ctx = self.container.pipeline_context();
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::BEGIN, false, false, false, false),
                |mut w| async move {
                    let r = MySqlTransactionManager::begin(w.inner_mut(), None)
                        .await
                        .map_err(sqlx_plugin_error);
                    (w, r)
                },
            )
            .await
            .map_err(plugin_error_to_sqlx)?;

            log::debug!("[AwsMySqlConnection] begin() completed");
            Ok(AwsMySqlTransaction {
                container: &self.container,
            })
        })
    }
}

impl<'c> Executor<'c> for &'c mut AwsMySqlConnection {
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
        let sql_owned = query.sql().to_owned();
        Box::pin(async_stream::stream! {
            // Contract: attach the query's SQL (raw or statement-backed, via
            // Execute::sql()) so plugins can read it through ctx.sql.
            // Exercised by the sqlx connectivity integration tests.
            let ctx = self.container.pipeline_context().with_sql(&sql_owned);
            let collected = run_execute(
                    self.container.plugins(),
                    &ctx,
                    &DBMethod::new(db_method::FETCH_MANY, false, false, false, false),
                    |mut w| async move {
                        use futures_util::TryStreamExt;
                        let stream = w.inner_mut().fetch_many(query);
                        let r = stream.try_collect::<Vec<_>>().await
                            .map_err(sqlx_plugin_error);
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
        let sql_owned = query.sql().to_owned();
        Box::pin(async move {
            // Contract: attach the query's SQL (raw or statement-backed, via
            // Execute::sql()) so plugins can read it through ctx.sql.
            // Exercised by the sqlx connectivity integration tests.
            let ctx = self.container.pipeline_context().with_sql(&sql_owned);
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new(db_method::FETCH_OPTIONAL, false, false, false, false),
                |mut w| async move {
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
        Box::pin(async move {
            self.container
                .plugin_service()
                .with_client_wrapper_async(|mut w| async move {
                    let r = w.inner_mut().prepare_with(sql, parameters).await;
                    (w, r)
                })
                .await
                .ok_or_else(|| Error::Protocol("connection wrapper not available".into()))?
        })
    }

    fn describe<'e, 'q>(self, sql: &'q str) -> BoxFuture<'e, Result<Describe<MySql>, Error>>
    where
        'q: 'e,
        'c: 'e,
    {
        Box::pin(async move {
            self.container
                .plugin_service()
                .with_client_wrapper_async(|mut w| async move {
                    let r = w.inner_mut().describe(sql).await;
                    (w, r)
                })
                .await
                .ok_or_else(|| Error::Protocol("connection wrapper not available".into()))?
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_advanced_rust_driver_wrapper_core::errors::plugin_error::{DriverError, ErrorInfo};
    use aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError;
    use rstest::*;

    // =========================================================================
    // plugin_error_to_sqlx — Driver variant (downcast succeeds)
    // =========================================================================

    #[rstest]
    fn plugin_error_to_sqlx_recovers_row_not_found() {
        let original = sqlx::Error::RowNotFound;
        let plugin_err = PluginError::Driver(DriverError::without_info(original));

        let recovered = plugin_error_to_sqlx(plugin_err);
        assert!(matches!(recovered, sqlx::Error::RowNotFound));
    }

    #[rstest]
    fn plugin_error_to_sqlx_recovers_configuration_error() {
        let original = sqlx::Error::Configuration("bad config".into());
        let plugin_err = PluginError::Driver(DriverError::without_info(original));

        let recovered = plugin_error_to_sqlx(plugin_err);
        assert!(matches!(recovered, sqlx::Error::Configuration(_)));
    }

    #[rstest]
    fn plugin_error_to_sqlx_recovers_pool_timed_out() {
        let original = sqlx::Error::PoolTimedOut;
        let plugin_err = PluginError::Driver(DriverError::without_info(original));

        let recovered = plugin_error_to_sqlx(plugin_err);
        assert!(matches!(recovered, sqlx::Error::PoolTimedOut));
    }

    // =========================================================================
    // plugin_error_to_sqlx — Driver variant (downcast fails: non-sqlx source)
    // =========================================================================

    #[rstest]
    fn plugin_error_to_sqlx_falls_back_to_protocol_for_non_sqlx_error() {
        let io_err = std::io::Error::new(std::io::ErrorKind::BrokenPipe, "pipe broke");
        let plugin_err = PluginError::Driver(DriverError::without_info(io_err));

        let recovered = plugin_error_to_sqlx(plugin_err);
        match recovered {
            sqlx::Error::Protocol(msg) => assert!(msg.contains("pipe broke")),
            other => panic!("expected Protocol, got: {:?}", other),
        }
    }

    // =========================================================================
    // plugin_error_to_sqlx — non-Driver variants
    // =========================================================================

    #[rstest]
    fn plugin_error_to_sqlx_configuration_becomes_protocol() {
        let plugin_err = PluginError::Configuration("something went wrong".into());

        let recovered = plugin_error_to_sqlx(plugin_err);
        match recovered {
            sqlx::Error::Protocol(msg) => assert!(msg.contains("something went wrong")),
            other => panic!("expected Protocol, got: {:?}", other),
        }
    }

    #[rstest]
    fn plugin_error_to_sqlx_failover_is_recoverable() {
        let plugin_err = PluginError::Failover(FailoverError::TransactionStateUnknown {
            cause: "connection reset".into(),
        });

        // A failover outcome is boxed into AnyDriverError so the typed
        // FailoverError can be recovered at the sqlx boundary.
        let recovered = plugin_error_to_sqlx(plugin_err);
        let failover = as_failover_error(&recovered).expect("expected a recoverable FailoverError");
        assert!(matches!(
            failover,
            FailoverError::TransactionStateUnknown { .. }
        ));
    }

    /// The three variants must stay distinguishable without reading messages,
    /// which is the whole point of carrying the typed error across.
    #[rstest]
    #[case(FailoverError::Success { cause: "x".into() })]
    #[case(FailoverError::TransactionStateUnknown { cause: "x".into() })]
    #[case(FailoverError::Failed { cause: "x".into() })]
    fn plugin_error_to_sqlx_preserves_every_failover_variant(#[case] fe: FailoverError) {
        let expected = std::mem::discriminant(&fe);
        let recovered = plugin_error_to_sqlx(PluginError::Failover(fe));
        let got = as_failover_error(&recovered).expect("expected a recoverable FailoverError");
        assert_eq!(std::mem::discriminant(got), expected);
    }

    // =========================================================================
    // plugin_error_to_sqlx — with ErrorInfo (still recovers)
    // =========================================================================

    #[rstest]
    fn plugin_error_to_sqlx_with_error_info_still_downcasts() {
        let original = sqlx::Error::PoolTimedOut;
        let info = ErrorInfo {
            sql_state: Some("08001".into()),
            error_code: Some(1045),
        };
        let plugin_err = PluginError::Driver(DriverError::new(original, info));

        let recovered = plugin_error_to_sqlx(plugin_err);
        assert!(matches!(recovered, sqlx::Error::PoolTimedOut));
    }

    // =========================================================================
    // connect() — error paths (no real DB required)
    // =========================================================================

    #[rstest]
    #[case::completely_invalid("not a url at all")]
    #[case::missing_scheme("localhost:3306/mydb")]
    #[case::empty("")]
    #[tokio::test]
    async fn connect_rejects_invalid_url(#[case] url: &str) {
        let app = App::new();
        let result = AwsMySqlConnection::connect(&app, url).await;
        assert!(result.is_err());
    }

    #[rstest]
    #[tokio::test]
    async fn connect_fails_on_unreachable_host() {
        // RFC 5737 TEST-NET address — guaranteed non-routable
        let app = App::new();
        let result = AwsMySqlConnection::connect(&app, "mysql://user:pass@192.0.2.1:3306/db").await;
        assert!(result.is_err());
    }

    #[rstest]
    #[tokio::test]
    async fn connect_fails_on_refused_port() {
        let app = App::new();
        let result =
            AwsMySqlConnection::connect(&app, "mysql://user:pass@127.0.0.1:19999/db").await;
        assert!(result.is_err());
    }

    // =========================================================================
    // connect_with() — error paths
    // =========================================================================

    #[rstest]
    #[tokio::test]
    async fn connect_with_fails_on_refused_port() {
        let options = MySqlConnectOptions::new()
            .host("127.0.0.1")
            .port(19999)
            .username("testuser")
            .database("testdb");
        let app = App::new();
        let result = AwsMySqlConnection::connect_with(&app, &options).await;
        assert!(result.is_err());
    }
}
