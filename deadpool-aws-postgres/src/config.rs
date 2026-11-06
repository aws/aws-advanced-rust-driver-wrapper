// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// Licensed under the Apache License, Version 2.0 (the "License").

//! The builder that assembles an [`AwsPostgresManager`] and the deadpool pool
//! configuration into an [`AwsPostgresPool`].

use std::sync::Arc;
use std::time::Duration;

use aws_tokio_postgres::{App, PluginError, TokioDriverDialect};
use deadpool::Runtime;
use deadpool::managed::Timeouts;
use tokio_postgres::Socket;
use tokio_postgres::tls::TlsConnect;

use crate::manager::{AwsPostgresManager, AwsPostgresPool, TlsConnector};

/// The default maximum pool size when the caller does not set one.
const DEFAULT_MAX_SIZE: usize = 10;

/// The default bound on recycling a connection at checkout, so a hung socket
/// cannot block `get()` indefinitely. A recycle that times out discards the
/// connection.
const DEFAULT_RECYCLE_TIMEOUT: Duration = Duration::from_secs(5);

/// Default timeouts: no wait or create bound (deadpool's defaults) and a
/// bounded recycle.
fn default_timeouts() -> Timeouts {
    Timeouts {
        recycle: Some(DEFAULT_RECYCLE_TIMEOUT),
        ..Timeouts::default()
    }
}

/// A builder for an [`AwsPostgresPool`].
///
/// Requires a wrapper connection string, a TLS connector, and a shared
/// [`App`]. Pool size, timeouts, deadpool runtime, and an optional
/// configuration profile have sensible defaults and can be overridden with the
/// fluent setters before calling [`build`](Self::build).
pub struct AwsPostgresPoolConfig<Tls> {
    conn_str: String,
    tls: Tls,
    app: Arc<App<TokioDriverDialect<Tls>>>,
    max_size: usize,
    timeouts: Timeouts,
    runtime: Runtime,
    profile_name: Option<String>,
}

impl<Tls> AwsPostgresPoolConfig<Tls>
where
    Tls: TlsConnector,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    /// Start a configuration from the required inputs: the wrapper connection
    /// string, the TLS connector, and the shared [`App`]. All other settings
    /// take their defaults (`max_size` 10, a 5 second recycle timeout with no
    /// wait or create timeout, the Tokio runtime, and no configuration
    /// profile).
    pub fn new(
        conn_str: impl Into<String>,
        tls: Tls,
        app: Arc<App<TokioDriverDialect<Tls>>>,
    ) -> Self {
        Self {
            conn_str: conn_str.into(),
            tls,
            app,
            max_size: DEFAULT_MAX_SIZE,
            timeouts: default_timeouts(),
            runtime: Runtime::Tokio1,
            profile_name: None,
        }
    }

    /// Set the maximum number of connections the pool will hold.
    pub fn max_size(mut self, max_size: usize) -> Self {
        self.max_size = max_size;
        self
    }

    /// Set the wait, create, and recycle timeouts.
    pub fn timeouts(mut self, timeouts: Timeouts) -> Self {
        self.timeouts = timeouts;
        self
    }

    /// Set the deadpool runtime used for timeout support.
    pub fn runtime(mut self, runtime: Runtime) -> Self {
        self.runtime = runtime;
        self
    }

    /// Open pooled connections against the named configuration profile.
    /// Leaving this unset uses the default configuration.
    pub fn profile_name(mut self, profile_name: impl Into<String>) -> Self {
        self.profile_name = Some(profile_name.into());
        self
    }

    /// Build the pool. Returns a [`PluginError::Configuration`] if deadpool
    /// rejects the resulting configuration.
    pub fn build(self) -> Result<AwsPostgresPool<Tls>, PluginError> {
        let manager = AwsPostgresManager::new(self.conn_str, self.tls, self.app, self.profile_name);

        AwsPostgresPool::builder(manager)
            .max_size(self.max_size)
            .timeouts(self.timeouts)
            .runtime(self.runtime)
            .build()
            .map_err(|e| PluginError::configuration(e.to_string()))
    }
}
