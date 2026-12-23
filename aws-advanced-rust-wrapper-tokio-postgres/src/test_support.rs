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

use crate::{TokioDriverDialect, TokioPgConnectionStringParser};
use aws_advanced_rust_wrapper_core::connection_plugin_service::PluginService;
use aws_advanced_rust_wrapper_core::connection_provider::ConnectionProviderManager;
use aws_advanced_rust_wrapper_core::{
    App, DatabaseFamily, FullServiceContainer, PipelineContext, PluginServiceHolder, Properties,
    build_plugin_chain,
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
    let mut no_plugins = Properties::new();
    no_plugins.set("wrapperPlugins", "");
    offline_container_with(&no_plugins)
}

/// An offline service container whose KMS encryption plugin holds `services`.
#[cfg(feature = "kms")]
pub(crate) fn offline_container_with_encryption(
    services: std::sync::Arc<
        aws_advanced_rust_wrapper_core::plugins::kms_encryption::EncryptionServices,
    >,
) -> FullServiceContainer<Dialect, TokioPgConnectionStringParser> {
    use aws_advanced_rust_wrapper_core::plugins::kms_encryption::attach_encryption_services;
    let mut props = Properties::new();
    props.set("wrapper_plugins", "sql_parser,kms_encryption");
    props.set("encryption_kms_region", "us-east-1");
    let container = offline_container_with(&props);
    assert!(attach_encryption_services(container.plugins(), services));
    container
}

/// An offline service container whose plugin chain is built from `props`.
fn offline_container_with(
    props: &Properties,
) -> FullServiceContainer<Dialect, TokioPgConnectionStringParser> {
    let plugin_service = PluginService::<Dialect>::new(
        Properties::new(),
        "postgresql://localhost:5432".to_string(),
        DatabaseFamily::Postgres,
        None,
    )
    .unwrap();
    let plugins =
        build_plugin_chain::<Dialect>(props, None, &[]).expect("the offline plugin chain builds");
    FullServiceContainer::new(
        plugins,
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

/// The wire bytes a parameter serializes to for `ty`, for asserting how a value
/// binds.
pub(crate) fn encode(param: &(dyn tokio_postgres::types::ToSql + Sync), ty: &Type) -> Vec<u8> {
    let mut out = BytesMut::new();
    param.to_sql_checked(ty, &mut out).unwrap();
    out.to_vec()
}
