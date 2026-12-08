// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// Licensed under the Apache License, Version 2.0 (the "License").

//! The deadpool manager for [`AwsClient`] and the concrete pool type alias.

use std::sync::Arc;

use aws_advanced_rust_wrapper_tokio_postgres::{
    App, AwsClient, AwsGenericClient, Error, TokioDriverDialect,
};
use deadpool::managed::{Manager, Metrics, RecycleError, RecycleResult};
use tokio_postgres::Socket;
use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};

const ROLLBACK_SQL: &str = "ROLLBACK";

/// Shorthand for the TLS connector bounds that [`AwsClient`] requires.
pub trait TlsConnector: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static {}

impl<T> TlsConnector for T
where
    T: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send + 'static,
    T::TlsConnect: Send,
    <T::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
}

/// A deadpool-managed pool of [`AwsClient`] wrapper connections.
///
/// Construct one with
/// [`AwsPostgresPoolConfig`](crate::AwsPostgresPoolConfig).
pub type AwsPostgresPool<Tls> = deadpool::managed::Pool<AwsPostgresManager<Tls>>;

/// A deadpool [`Manager`] for [`AwsClient`] connections.
///
/// Recycle runs `ROLLBACK`; any error discards the connection. Recycle runs
/// through the plugin chain and can trigger a failover, so keep a recycle
/// timeout set.
pub struct AwsPostgresManager<Tls> {
    conn_str: String,
    tls: Tls,
    app: Arc<App<TokioDriverDialect<Tls>>>,
    profile_name: Option<String>,
}

impl<Tls> AwsPostgresManager<Tls>
where
    Tls: TlsConnector,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    /// Create a manager. `profile_name` selects a configuration profile; `None`
    /// uses the default configuration.
    pub fn new(
        conn_str: String,
        tls: Tls,
        app: Arc<App<TokioDriverDialect<Tls>>>,
        profile_name: Option<String>,
    ) -> Self {
        Self {
            conn_str,
            tls,
            app,
            profile_name,
        }
    }
}

impl<Tls> Manager for AwsPostgresManager<Tls>
where
    Tls: TlsConnector,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    type Type = AwsClient<Tls>;
    type Error = aws_advanced_rust_wrapper_tokio_postgres::Error;

    async fn create(&self) -> Result<AwsClient<Tls>, Error> {
        match &self.profile_name {
            None => AwsClient::connect(&self.conn_str, self.tls.clone(), &self.app).await,
            Some(profile) => {
                AwsClient::connect_with_profile(
                    &self.conn_str,
                    self.tls.clone(),
                    &self.app,
                    profile,
                )
                .await
            }
        }
    }

    async fn recycle(
        &self,
        client: &mut AwsClient<Tls>,
        _metrics: &Metrics,
    ) -> RecycleResult<Error> {
        // Unconditional: tracked state can miss a transaction opened with raw
        // SQL, for example after a `BEGIN` batch that failed partway. It also
        // replaces the health check, because an aborted transaction rejects
        // every other statement until rolled back.
        client.batch_execute(ROLLBACK_SQL).await.map_err(|err| {
            log::warn!("ROLLBACK during pool recycle failed, discarding connection: {err}");
            RecycleError::Backend(err)
        })
    }
}
