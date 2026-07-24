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
use crate::query_executor::sqlx_plugin_error;
use aws_advanced_rust_driver_wrapper_core::db_method::DBMethod;
use aws_advanced_rust_driver_wrapper_core::errors::pg_error_handler::PgErrorHandler;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, FullServiceContainer, PluginError, run_execute, service_utility,
};
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use sqlx::postgres::{
    PgConnectOptions, PgQueryResult, PgRow, PgStatement, PgTransactionManager, PgTypeInfo,
};
use sqlx::{ConnectOptions, Describe, Either, Error, Executor, Postgres, TransactionManager};

mod transaction;
use transaction::AwsPgTransaction;

/// Convert a PluginError back to sqlx::Error at the Executor trait boundary.
///
/// The plugin chain operates on `PluginError` (driver-agnostic) so that plugins
/// like failover can classify errors via `ErrorInfo` without driver-specific types.
/// However, sqlx's `Executor` trait requires `Result<T, sqlx::Error>` at the public
/// API boundary. This function recovers the original `sqlx::Error` from the boxed
/// source inside `DriverError` via downcast — this is safe because we know the sqlx
/// crate is the one that boxed it in the first place (via `sqlx_plugin_error`).
/// For non-driver errors (failover, config), falls back to `Error::Protocol`.
pub(crate) fn plugin_error_to_sqlx(e: PluginError) -> sqlx::Error {
    match e {
        PluginError::Driver(de) => match de.source.downcast::<sqlx::Error>() {
            Ok(sqlx_err) => *sqlx_err,
            Err(other) => Error::Protocol(other.to_string()),
        },
        other => Error::Protocol(other.to_string()),
    }
}

/// A PostgreSQL connection wrapper (AwsWrapperConnection-style).
/// Owns a FullServiceContainer that holds the plugin manager and plugin service.
#[derive(Debug)]
pub struct AwsPgConnection {
    container:
        FullServiceContainer<SqlxPgDriverDialect, SqlxPgConnectionStringParser, PgErrorHandler>,
}

impl AwsPgConnection {
    pub fn connect(url: &str) -> BoxFuture<'static, Result<Self, sqlx::Error>> {
        let url = url.to_string();
        Box::pin(async move {
            log::debug!("[AwsPgConnection] connect() called with url={}", url);
            let parser = SqlxPgConnectionStringParser;
            let container = service_utility::create_standard_service_container(
                SqlxPgDriverDialect,
                parser,
                &url,
                None,
                None,
            )
            .await
            .map_err(|e| sqlx::Error::Configuration(e.to_string().into()))?;

            log::debug!("[AwsPgConnection] connect() completed successfully");
            Ok(Self { container })
        })
    }

    pub fn connect_with(options: &PgConnectOptions) -> BoxFuture<'_, Result<Self, sqlx::Error>> {
        Box::pin(async move {
            let url = options.to_url_lossy().to_string();
            Self::connect(&url).await
        })
    }

    pub fn container(
        &self,
    ) -> &FullServiceContainer<SqlxPgDriverDialect, SqlxPgConnectionStringParser, PgErrorHandler>
    {
        &self.container
    }

    pub fn begin<'a>(&'a mut self) -> BoxFuture<'a, Result<AwsPgTransaction<'a>, Error>> {
        Box::pin(async move {
            log::debug!("[AwsPgConnection] begin() called");
            let ctx = self.container.pipeline_context();
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new("begin", false, false, false, false),
                |mut w| async move {
                    let r = PgTransactionManager::begin(w.inner_mut(), None)
                        .await
                        .map_err(sqlx_plugin_error);
                    (w, r)
                },
            )
            .await
            .map_err(plugin_error_to_sqlx)?;

            log::debug!("[AwsPgConnection] begin() completed");
            Ok(AwsPgTransaction {
                container: &self.container,
            })
        })
    }
}

impl<'c> Executor<'c> for &'c mut AwsPgConnection {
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
        let sql_owned = query.sql().to_owned();
        Box::pin(async_stream::stream! {
            let ctx = self.container.pipeline_context().with_sql(&sql_owned);
            let collected = run_execute(
                    self.container.plugins(),
                    &ctx,
                    &DBMethod::new("fetch_many", false, false, false, false),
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

    fn fetch_optional<'e, 'q, E>(self, query: E) -> BoxFuture<'e, Result<Option<PgRow>, Error>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, Postgres>,
    {
        let sql_owned = query.sql().to_owned();
        Box::pin(async move {
            let ctx = self.container.pipeline_context().with_sql(&sql_owned);
            run_execute(
                self.container.plugins(),
                &ctx,
                &DBMethod::new("fetch_optional", false, false, false, false),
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
        parameters: &'e [PgTypeInfo],
    ) -> BoxFuture<'e, Result<PgStatement<'q>, Error>>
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

    fn describe<'e, 'q>(self, sql: &'q str) -> BoxFuture<'e, Result<Describe<Postgres>, Error>>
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
