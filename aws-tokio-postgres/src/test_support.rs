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

//! Shared test helpers for this crate's unit tests.

use crate::client_wrapper::TokioPgClientWrapper;
use crate::{TokioDriverDialect, TokioPgConnectionStringParser};
use aws_advanced_rust_driver_wrapper_core::connection_plugin_service::PluginService;
use aws_advanced_rust_driver_wrapper_core::connection_provider::ConnectionProviderManager;
use aws_advanced_rust_driver_wrapper_core::{
    App, DatabaseFamily, FullServiceContainer, PipelineContext, PluginServiceHolder, PooledConn,
    Properties,
};
use bytes::BytesMut;
use tokio_postgres::NoTls;
use tokio_postgres::types::Type;

pub(crate) type Dialect = TokioDriverDialect<NoTls>;

/// Owns everything a [`PipelineContext`] borrows, so a test can build one
/// without opening a connection.
pub(crate) struct ContextFixture {
    app: App<Dialect>,
    dialect: Dialect,
    parser: TokioPgConnectionStringParser,
    holder: PluginServiceHolder<Dialect>,
    cpm: ConnectionProviderManager<Dialect>,
}

impl ContextFixture {
    pub(crate) fn new() -> Self {
        let plugin_service = PluginService::<Dialect>::new(
            Properties::new(),
            "postgresql://localhost:5432".to_string(),
            DatabaseFamily::Postgres,
            None,
        )
        .unwrap();
        Self {
            app: App::new(),
            dialect: TokioDriverDialect::new(NoTls),
            parser: TokioPgConnectionStringParser,
            holder: PluginServiceHolder::Full(plugin_service),
            cpm: ConnectionProviderManager::new(),
        }
    }

    pub(crate) fn ctx(&self) -> PipelineContext<'_, Dialect, TokioPgConnectionStringParser> {
        PipelineContext::new(
            Properties::new(),
            &self.dialect,
            &self.parser,
            &self.holder,
            self.app.core_services(),
            &self.cpm,
            #[cfg(feature = "iam")]
            None,
        )
    }
}

/// A service container with an empty plugin chain and no open connection, for
/// testing what a client reads from its container.
pub(crate) fn offline_container() -> FullServiceContainer<Dialect, TokioPgConnectionStringParser> {
    let plugin_service = PluginService::<Dialect>::new(
        Properties::new(),
        "postgresql://localhost:5432".to_string(),
        DatabaseFamily::Postgres,
        None,
    )
    .unwrap();
    FullServiceContainer::new(
        Vec::new(),
        PluginServiceHolder::Full(plugin_service),
        TokioDriverDialect::new(NoTls),
        TokioPgConnectionStringParser,
        App::<Dialect>::new().core_services(),
        None,
        ConnectionProviderManager::new(),
        #[cfg(feature = "iam")]
        None,
    )
}

/// A TLS connector for live tests, trusting the web PKI roots and the bundled
/// RDS CA certificates. With `sslmode=prefer` it also reaches plaintext servers.
pub(crate) fn live_tls() -> tokio_postgres_rustls::MakeRustlsConnect {
    let mut roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let bundle = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/global-bundle.pem");
    if let Ok(pem) = std::fs::read(bundle) {
        for cert in rustls_pemfile::certs(&mut pem.as_slice()).flatten() {
            let _ = roots.add(cert);
        }
    }
    let config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    tokio_postgres_rustls::MakeRustlsConnect::new(config)
}

/// A pool guard that never yields a connection, so a wrapper can be built
/// offline. A live `tokio_postgres::Client` cannot be constructed without a
/// server, so any test using this must stay clear of `inner_mut`.
struct OfflineGuard;

impl PooledConn<tokio_postgres::Client> for OfflineGuard {
    fn inner_mut(&mut self) -> &mut tokio_postgres::Client {
        unimplemented!("offline tests never reach the connection")
    }
}

/// A client wrapper that carries no connection, for exercising pipeline paths
/// that stop short of the driver call.
pub(crate) fn offline_wrapper() -> TokioPgClientWrapper {
    TokioPgClientWrapper::from_pool_guard(Box::new(OfflineGuard))
}

/// The wire bytes a parameter serializes to for `ty`, for asserting how a value
/// binds.
pub(crate) fn encode(param: &(dyn tokio_postgres::types::ToSql + Sync), ty: &Type) -> Vec<u8> {
    let mut out = BytesMut::new();
    param.to_sql_checked(ty, &mut out).unwrap();
    out.to_vec()
}
