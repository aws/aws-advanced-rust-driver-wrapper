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

//! A database stand-in for the offline pipeline benches.
//!
//! `BenchDialect` opens a `BenchWrapper` without I/O, so the plugin chain,
//! plugin service and connection provider run their real code against it.

use aws_advanced_rust_driver_wrapper_core::client_wrapper::{
    ClientWrapper, RollbackFuture, SessionStateMutable, SessionValues, TransactionState,
};
use aws_advanced_rust_driver_wrapper_core::connection_plugin_service::PluginService;
use aws_advanced_rust_driver_wrapper_core::connection_props::ConnectionStringParser;
use aws_advanced_rust_driver_wrapper_core::connection_provider::ConnectionProviderManager;
use aws_advanced_rust_driver_wrapper_core::database_dialect::TopologyInfo;
use aws_advanced_rust_driver_wrapper_core::database_dialect::dialect::DatabaseDialectType;
use aws_advanced_rust_driver_wrapper_core::db_method::{self, DBMethod};
use aws_advanced_rust_driver_wrapper_core::driver_dialect::{
    CreateWrapperFuture, DatabaseFamily, DriverDialect, QueryExecutor, SqlValue,
};
use aws_advanced_rust_driver_wrapper_core::errors::plugin_error::DriverError;
use aws_advanced_rust_driver_wrapper_core::host_info::{HostRole, HostSpec, HostSpecBuilder};
use aws_advanced_rust_driver_wrapper_core::property_definition::PLUGINS;
use aws_advanced_rust_driver_wrapper_core::{
    App, PipelineContext, PluginChain, PluginServiceHolder, Properties, build_plugin_chain,
};
use aws_tokio_postgres::TokioPgConnectionStringParser;

/// Non-RDS host with the dialect pinned, so no plugin probes topology or
/// detects the dialect.
pub const URL: &str = "postgresql://bench:bench@db.bench.internal:5432/bench?wrapperDialect=pg";

pub type Parser = TokioPgConnectionStringParser;

#[derive(Debug, Default)]
pub struct BenchConn;

#[derive(Debug, Default)]
pub struct BenchWrapper {
    conn: BenchConn,
    transaction_state: TransactionState,
    session_values: SessionValues,
}

impl BenchWrapper {
    pub fn new() -> Self {
        Self::default()
    }
}

impl SessionStateMutable for BenchWrapper {
    fn session_values(&self) -> &SessionValues {
        &self.session_values
    }

    fn session_values_mut(&mut self) -> &mut SessionValues {
        &mut self.session_values
    }
}

impl ClientWrapper for BenchWrapper {
    type Inner = BenchConn;

    fn inner_mut(&mut self) -> &mut Self::Inner {
        &mut self.conn
    }

    fn transaction_state(&self) -> TransactionState {
        self.transaction_state
    }

    fn set_transaction_state(&mut self, state: TransactionState) {
        self.transaction_state = state;
    }

    fn rollback(&mut self) -> RollbackFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

/// Answers every query with an empty result, except the host-role probe,
/// which reports a writer so role verification on open succeeds.
pub struct BenchExecutor;

#[async_trait::async_trait]
impl QueryExecutor for BenchExecutor {
    async fn check_exists(&mut self, _sql: &str) -> Result<bool, DriverError> {
        Ok(false)
    }
    async fn check_writer_id_exists(
        &mut self,
        _sql: &str,
        _dialect_type: DatabaseDialectType,
    ) -> Result<bool, DriverError> {
        Ok(false)
    }
    async fn query_bool(&mut self, _sql: &str) -> Result<Option<bool>, DriverError> {
        Ok(Some(false))
    }
    async fn query_int(&mut self, _sql: &str) -> Result<Option<i64>, DriverError> {
        Ok(None)
    }
    async fn query_string(&mut self, _sql: &str) -> Result<Option<String>, DriverError> {
        Ok(None)
    }
    async fn query_string_pair(
        &mut self,
        _sql: &str,
    ) -> Result<Option<(String, String)>, DriverError> {
        Ok(None)
    }
    async fn query_rows(&mut self, _sql: &str) -> Result<Vec<Vec<SqlValue>>, DriverError> {
        Ok(Vec::new())
    }
    async fn query_topology(
        &mut self,
        _topology_info: TopologyInfo,
        _pattern: &str,
        _port: u16,
        _dialect_type: DatabaseDialectType,
    ) -> Result<Vec<HostSpec>, DriverError> {
        Ok(Vec::new())
    }
}

pub const NETWORK_BOUND_METHODS: &[&str] = &[
    db_method::EXECUTE,
    db_method::QUERY,
    db_method::QUERY_ONE,
    db_method::QUERY_OPT,
    db_method::BATCH_EXECUTE,
    db_method::SIMPLE_QUERY,
    db_method::BEGIN,
    db_method::COMMIT,
    db_method::ROLLBACK,
];

fn method(name: &'static str) -> DBMethod {
    DBMethod::new(name, false, false, false, false)
}

/// A Postgres-like dialect whose connections are `BenchWrapper`s.
#[derive(Debug, Clone, Default)]
pub struct BenchDialect;

impl DriverDialect for BenchDialect {
    type Wrapper = BenchWrapper;
    type Executor<'a> = BenchExecutor;

    fn database_family(&self) -> DatabaseFamily {
        DatabaseFamily::Postgres
    }
    fn create_client_wrapper(&self, _props: &Properties) -> CreateWrapperFuture<'_, Self::Wrapper> {
        Box::pin(async { Ok(BenchWrapper::new()) })
    }
    fn query_executor<'a>(&self, _wrapper: &'a mut Self::Wrapper) -> Self::Executor<'a> {
        BenchExecutor
    }
    fn execute_sql_methods(&self) -> Vec<DBMethod> {
        vec![
            method(db_method::EXECUTE),
            method(db_method::QUERY),
            method(db_method::QUERY_ONE),
            method(db_method::QUERY_OPT),
            method(db_method::BATCH_EXECUTE),
            method(db_method::SIMPLE_QUERY),
        ]
    }
    fn open_transaction_methods(&self) -> Vec<DBMethod> {
        vec![method(db_method::BEGIN)]
    }
    fn close_transaction_methods(&self) -> Vec<DBMethod> {
        vec![method(db_method::COMMIT), method(db_method::ROLLBACK)]
    }
    fn network_bound_methods(&self) -> &'static [&'static str] {
        NETWORK_BOUND_METHODS
    }
}

/// Owns everything a `PipelineContext` borrows, plus the plugin chain.
pub struct Fixture {
    app: App<BenchDialect>,
    dialect: BenchDialect,
    parser: Parser,
    holder: PluginServiceHolder<BenchDialect>,
    cpm: ConnectionProviderManager<BenchDialect>,
    plugins: PluginChain,
    host: HostSpec,
}

impl Fixture {
    /// A fixture for `URL`. `plugins` sets `wrapperPlugins`; `None` keeps the
    /// default chain.
    pub fn new(plugins: Option<&str>) -> Self {
        let parser = Parser::default();
        let props = Self::props_for(plugins);
        let dialect = BenchDialect;
        let plugin_chain = Self::chain(&props);
        let service = PluginService::new(
            props.clone(),
            URL.to_string(),
            DatabaseFamily::Postgres,
            None,
        )
        .expect("create plugin service");
        let holder = PluginServiceHolder::Full(service);
        let host = HostSpecBuilder::from_properties(&props)
            .role(HostRole::Writer)
            .build()
            .expect("build mock host spec");
        holder.set_initial_connection_host_spec(host.clone());
        Self {
            app: App::new(),
            dialect,
            parser,
            holder,
            cpm: ConnectionProviderManager::new(),
            plugins: plugin_chain,
            host,
        }
    }

    /// Sets the host list to the fixture's host as writer plus `readers`
    /// readers, as a topology refresh would on a cluster.
    pub fn with_readers(self, readers: usize) -> Self {
        let mut hosts = vec![self.host.clone()];
        hosts.extend((0..readers).map(|i| {
            HostSpecBuilder::new()
                .copy_from(&self.host)
                .host(format!("reader-{i}.bench.internal"))
                .role(HostRole::Reader)
                .build()
                .expect("build mock reader host spec")
        }));
        self.holder.set_hosts(hosts);
        self
    }

    /// Builds the plugin chain for `props`, as every new connection does.
    pub fn chain(props: &Properties) -> PluginChain {
        build_plugin_chain::<BenchDialect>(props, None, BenchDialect.network_bound_methods())
            .expect("build plugin chain")
    }

    /// `URL` parsed with `wrapperPlugins` set to `plugins`, or the default chain
    /// when `None`.
    pub fn props_for(plugins: Option<&str>) -> Properties {
        let mut props = Parser::default().parse(URL).expect("parse mock URL");
        if let Some(codes) = plugins {
            PLUGINS.set(&mut props, codes);
        }
        props
    }

    /// The connection properties, as parsed from `URL`.
    pub fn props(&self) -> Properties {
        self.holder.props()
    }

    pub fn plugins(&self) -> &PluginChain {
        &self.plugins
    }

    pub fn host(&self) -> &HostSpec {
        &self.host
    }

    /// A pipeline context built the way a client builds one per call.
    pub fn ctx(&self) -> PipelineContext<'_, BenchDialect, Parser> {
        PipelineContext::new(
            self.holder.props(),
            &self.dialect,
            &self.parser,
            &self.holder,
            self.app.core_services(),
            &self.cpm,
            #[cfg(feature = "iam")]
            None,
        )
    }

    /// Installs an open connection, as the client does after the open pipeline.
    pub fn install_connection(&self, rt: &tokio::runtime::Runtime) {
        rt.block_on(self.holder.set_initial_connection(
            &self.plugins,
            BenchWrapper::new(),
            self.host.clone(),
            None,
        ));
    }
}
