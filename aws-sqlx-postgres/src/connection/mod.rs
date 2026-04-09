//! Connection types for AWS RDS PostgreSQL.
//!
//! AwsPgConnection only calls the open pipeline; the dialect's create_client_wrapper
//! opens the connection inside the ClientWrapper constructor.

use aws_advanced_rust_wrapper_core::{
    ClientWrapper, ConnectionPluginManager, ConnectionProps, TransactionState,
};
use crate::connection_props::PgConnectionProps;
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
///
/// Connect calls the open pipeline only; the dialect creates the ClientWrapper,
/// and the connection is opened inside the wrapper constructor.
#[derive(Debug)]
pub struct AwsPgConnection {
    plugin_manager: ConnectionPluginManager<SqlxDriverDialect>,
}

impl AwsPgConnection {
    /// Establish a new database connection via the Open pipeline.
    /// The dialect's create_client_wrapper is called; the wrapper opens the connection in its constructor.
    pub fn connect(url: &str) -> BoxFuture<'static, Result<Self, sqlx::Error>> {
        let url = url.to_string();
        Box::pin(async move {
            let props = PgConnectionProps::from_url(&url)
                .map_err(|e| sqlx::Error::Configuration(e.to_string().into()))?;

            let mut plugin_manager =
                ConnectionPluginManager::new(Arc::new(SqlxDriverDialect::default()), props);

            plugin_manager.open().await?;

            Ok(Self { plugin_manager })
        })
    }

    /// Establish a connection with the provided options.
    pub fn connect_with(
        options: &PgConnectOptions,
    ) -> BoxFuture<'_, Result<Self, sqlx::Error>> {
        Box::pin(async move {
            let url = options.to_url_lossy().to_string();
            Self::connect(&url).await
        })
    }

    /// Access the plugin manager (e.g. for Execute pipeline with custom lambda).
    pub fn plugin_manager_mut(
        &mut self,
    ) -> &mut ConnectionPluginManager<SqlxDriverDialect> {
        &mut self.plugin_manager
    }

    /// Begin a transaction and return a transaction guard.
    ///
    /// The guard implements `Executor`, and every query inside the transaction
    /// routes through `ConnectionPluginManager::execute(...)`.
    pub fn begin<'a>(
        &'a mut self,
    ) -> BoxFuture<'a, Result<AwsPgTransaction<'a>, Error>> {
        Box::pin(async move {
            // Start transaction using SQLx's internal transaction manager
            // (the same mechanism used by `Connection::begin()`).
            let res = self
                .plugin_manager
                .execute(|w| async {
                    let r = PgTransactionManager::begin(w.inner_mut(), None).await;
                    if r.is_ok() {
                        w.set_transaction_state(TransactionState::Active);
                    }
                    r
                })
                .await
                .map_err(|_| Error::PoolTimedOut)?;

            // `res` is `Result<(), sqlx::Error>`.
            res?;

            Ok(AwsPgTransaction {
                plugin_manager: &mut self.plugin_manager,
            })
        })
    }
}

// -----------------------------------------------------------------------------
// Executor trait — uses Execute pipeline with lambda
// -----------------------------------------------------------------------------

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
        // Execute pipeline: fetch_many returns a Stream that borrows the connection.
        // We must consume it inside the closure; collect to Vec, then yield from Vec.
        let this = self;
        Box::pin(async_stream::stream! {
            let collected = this
                .plugin_manager
                .execute(|w| async {
                    use futures_util::TryStreamExt;
                    let stream = w.inner_mut().fetch_many(query);
                    stream.try_collect::<Vec<_>>().await
                })
                .await;

            match collected {
                Ok(Ok(vec)) => {
                    for item in vec {
                        yield Ok(item);
                    }
                }
                Ok(Err(e)) => {
                    yield Err(e);
                }
                Err(_) => {
                    yield Err(Error::PoolTimedOut);
                }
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
        let this = self;
        Box::pin(async move {
            this.plugin_manager
                .execute(|w| w.inner_mut().fetch_optional(query))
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
            this.plugin_manager
                .execute(|w| w.inner_mut().prepare_with(sql, parameters))
                .await
                .map_err(|_| Error::PoolTimedOut)?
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
        let this = self;
        Box::pin(async move {
            this.plugin_manager
                .execute(|w| w.inner_mut().describe(sql))
                .await
                .map_err(|_| Error::PoolTimedOut)?
        })
    }
}
