// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// Licensed under the Apache License, Version 2.0 (the "License").

//! The deadpool manager for [`AwsClient`] and the concrete pool type alias.

use std::sync::Arc;

use aws_tokio_postgres::{App, AwsClient, AwsGenericClient, PluginError, TokioDriverDialect};
use deadpool::managed::{Manager, Metrics, RecycleError, RecycleResult};
use tokio_postgres::Socket;
use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};

/// Ends any transaction left open by the previous borrower; also the recycle
/// health check.
const ROLLBACK_SQL: &str = "ROLLBACK";

/// Shorthand for the full TLS connector bound set that [`AwsClient`] requires.
///
/// Expressed as a sealed-style marker trait with a blanket impl so the long
/// bound list is written once. It is an internal readability aid and is not
/// part of the public API.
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

/// A deadpool [`Manager`] that creates and recycles [`AwsClient`] connections.
///
/// Each [`create`](Manager::create) opens a connection through the wrapper
/// plugin chain; each [`recycle`](Manager::recycle) health-checks the
/// connection and rolls back any open transaction before reuse. Session
/// settings changed with raw SQL (`SET ...`) are owned by the application and
/// persist across checkouts.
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
    /// Create a manager that opens connections with `conn_str` and `tls`
    /// against the shared `app`. When `profile_name` is `Some`, connections
    /// are opened against that registered configuration profile; when `None`,
    /// the default configuration is used.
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
    type Error = PluginError;

    async fn create(&self) -> Result<AwsClient<Tls>, PluginError> {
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
    ) -> RecycleResult<PluginError> {
        // End any transaction the previous borrower left open. This runs
        // unconditionally: dropping an `AwsTransaction` cannot send ROLLBACK
        // and clears the tracked state, so tracked state cannot gate it. It
        // also runs first, because a transaction aborted by a failed statement
        // rejects every other statement until it is rolled back. The round trip
        // doubles as the health check; any error (including a failover)
        // discards the connection. With no transaction open, Postgres answers
        // with a notice that tokio-postgres logs at info level.
        // TODO: restore wrapper-tracked session state (read-only, isolation,
        // schema) once the session state service applies it to the server.
        client.batch_execute(ROLLBACK_SQL).await.map_err(|err| {
            log::warn!("ROLLBACK during pool recycle failed, discarding connection: {err}");
            RecycleError::Backend(err)
        })
    }
}
