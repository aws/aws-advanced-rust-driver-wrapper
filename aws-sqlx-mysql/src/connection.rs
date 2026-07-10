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
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, FullServiceContainer, TransactionState, run_execute, service_utility,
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

/// A MySql connection wrapper (AwsWrapperConnection-style).
/// Owns a FullServiceContainer that holds the plugin manager and plugin service.
#[derive(Debug)]
pub struct AwsMySqlConnection {
    container: FullServiceContainer<SqlxMySqlDriverDialect, SqlxMySqlConnectionStringParser>,
}

impl AwsMySqlConnection {
    pub fn connect(url: &str) -> BoxFuture<'static, Result<Self, sqlx::Error>> {
        let url = url.to_string();
        Box::pin(async move {
            log::debug!("[AwsMySqlConnection] connect() called with url={}", url);
            let parser = SqlxMySqlConnectionStringParser;
            let container = service_utility::create_standard_service_container(
                SqlxMySqlDriverDialect,
                parser,
                &url,
                None,
            )
                .await
                .map_err(|e| sqlx::Error::Configuration(e.to_string().into()))?;

            log::debug!("[AwsMySqlConnection] connect() completed successfully");
            Ok(Self { container })
        })
    }

    pub fn connect_with(options: &MySqlConnectOptions) -> BoxFuture<'_, Result<Self, sqlx::Error>> {
        Box::pin(async move {
            let url = options.to_url_lossy().to_string();
            Self::connect(&url).await
        })
    }

    pub fn container(
        &self,
    ) -> &FullServiceContainer<SqlxMySqlDriverDialect, SqlxMySqlConnectionStringParser> {
        &self.container
    }

    pub fn begin<'a>(&'a mut self) -> BoxFuture<'a, Result<AwsMySqlTransaction<'a>, Error>> {
        Box::pin(async move {
            log::debug!("[AwsMySqlConnection] begin() called");
            let ctx = self.container.pipeline_context();
            let res = run_execute(
                self.container.plugins(),
                &ctx,
                "begin",
                |mut w| async move {
                    let r = MySqlTransactionManager::begin(w.inner_mut(), None).await;
                    if r.is_ok() {
                        w.set_transaction_state(TransactionState::Active);
                    }
                    (w, r)
                },
            )
                .await
                .map_err(|_| Error::PoolTimedOut)?;

            res?;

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
        Box::pin(async_stream::stream! {
            let ctx = self.container.pipeline_context();
            let collected = run_execute(
                    self.container.plugins(),
                    &ctx,
                    "fetch_many",
                    |mut w| async move {
                        use futures_util::TryStreamExt;
                        let stream = w.inner_mut().fetch_many(query);
                        let r = stream.try_collect::<Vec<_>>().await;
                        (w, r)
                    },
                )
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

    fn fetch_optional<'e, 'q, E>(self, query: E) -> BoxFuture<'e, Result<Option<MySqlRow>, Error>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, MySql>,
    {
        Box::pin(async move {
            let ctx = self.container.pipeline_context();
            run_execute(
                self.container.plugins(),
                &ctx,
                "fetch_optional",
                |mut w| async move {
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
                .ok_or(Error::PoolTimedOut)?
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
                .ok_or(Error::PoolTimedOut)?
        })
    }
}
