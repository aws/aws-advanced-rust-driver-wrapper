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

use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, CoreServicesContainer, FullServiceContainer,
    ServiceContainerConfig, TransactionState, service_utility, run_execute,
};
use crate::connection_props::SqlxPgConnectionStringParser;
use crate::dialect::SqlxDriverDialect;
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use sqlx::postgres::{
    PgConnectOptions, PgQueryResult, PgRow, PgStatement, PgTransactionManager, PgTypeInfo,
};
use sqlx::{ConnectOptions, Describe, Either, Error, Executor, Postgres, TransactionManager};
use std::sync::Arc;

mod transaction;
use transaction::AwsPgTransaction;

/// A PostgreSQL connection wrapper (AwsWrapperConnection-style).
/// Owns a FullServiceContainer that holds the plugin manager and plugin service.
#[derive(Debug)]
pub struct AwsPgConnection {
    container: FullServiceContainer<SqlxDriverDialect>,
}

impl AwsPgConnection {
    pub fn connect(url: &str) -> BoxFuture<'static, Result<Self, sqlx::Error>> {
        let url = url.to_string();
        Box::pin(async move {
            log::debug!("[AwsPgConnection] connect() called with url={}", url);
            let parser = SqlxPgConnectionStringParser;
            let core_services = CoreServicesContainer::instance();
            let config = ServiceContainerConfig {
                core_services,
                configuration_profile: None,
            };
            let container = service_utility::create_standard_service_container(
                    Arc::new(SqlxDriverDialect),
                    parser,
                    &url,
                    config,
                )
                .await
                .map_err(|e| sqlx::Error::Configuration(e.to_string().into()))?;

            log::debug!("[AwsPgConnection] connect() completed successfully");
            Ok(Self { container })
        })
    }

    pub fn connect_with(
        options: &PgConnectOptions,
    ) -> BoxFuture<'_, Result<Self, sqlx::Error>> {
        Box::pin(async move {
            let url = options.to_url_lossy().to_string();
            Self::connect(&url).await
        })
    }

    pub fn container(&self) -> &FullServiceContainer<SqlxDriverDialect> {
        &self.container
    }

    pub fn begin<'a>(
        &'a mut self,
    ) -> BoxFuture<'a, Result<AwsPgTransaction<'a>, Error>> {
        Box::pin(async move {
            log::debug!("[AwsPgConnection] begin() called");
            let res = run_execute(
                    self.container.plugins(),
                    self.container.plugin_service(),
                    "begin",
                    |mut w| async move {
                        let r = PgTransactionManager::begin(w.inner_mut(), None).await;
                        if r.is_ok() {
                            w.set_transaction_state(TransactionState::Active);
                        }
                        (w, r)
                    },
                )
                .await
                .map_err(|_| Error::PoolTimedOut)?;

            res?;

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
        Box::pin(async_stream::stream! {
            let collected = run_execute(
                    self.container.plugins(),
                    self.container.plugin_service(),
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

    fn fetch_optional<'e, 'q, E>(
        self,
        query: E,
    ) -> BoxFuture<'e, Result<Option<PgRow>, Error>>
    where
        'q: 'e,
        'c: 'e,
        E: 'q + sqlx::Execute<'q, Postgres>,
    {
        Box::pin(async move {
            run_execute(
                self.container.plugins(),
                self.container.plugin_service(),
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
                .ok_or(Error::PoolTimedOut)?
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
