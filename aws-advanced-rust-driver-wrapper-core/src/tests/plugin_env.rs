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

//! A ready-made environment for driving a plugin's open and execute pipelines
//! in unit tests.
//!
//! A [`PipelineContext`] borrows every service it exposes, so a test needs
//! something to own them for the duration of the call. [`PluginEnv`] is that
//! owner: build one, then call [`PluginEnv::ctx`] for a context pointing at it.
//!
//! [`OpenLog`] plus [`terminal`] stand in for the rest of the chain, recording
//! which hosts were dialled and replaying a scripted sequence of outcomes.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use crate::connection_plugin_service::{PluginService, PluginServiceHolder};
use crate::connection_provider::ConnectionProviderManager;
use crate::core_services_container::CoreServicesContainer;
use crate::driver_dialect::DatabaseFamily;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::plugin_error::{ErrorInfo, PluginError};
use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::HostListProviderService;
use crate::host_list_provider::topology_utils::TopologyUtils;
use crate::host_list_provider::traits::HostListProvider;
use crate::pipeline_context::PipelineContext;
use crate::plugins::OpenFunc;
use crate::plugins::connection_plugin::ConnectionPlugin;
use crate::plugins::default_connection_plugin::DefaultConnectionPlugin;
use crate::properties::Properties;
use crate::property_definition;
use crate::tests::mock::{MockParser, MockWrapper, ScriptedDialect};

/// The default port tests connect on.
pub const TEST_PORT: u16 = 5432;

/// Build a [`HostSpec`] whose host id is the first DNS label of `name`.
pub fn host(name: &str, role: HostRole) -> HostSpec {
    let host_id = name.split('.').next().unwrap_or(name).to_string();
    HostSpec::new(host_id, name.to_string(), TEST_PORT, role, 0)
}

/// A driver-level error carrying `sql_state`, so error classification routes it
/// the way a real driver error would.
pub fn driver_error(sql_state: &str) -> PluginError {
    PluginError::driver_with_info(
        std::io::Error::other(format!("simulated {sql_state}")),
        ErrorInfo {
            sql_state: Some(sql_state.to_string()),
            error_code: None,
        },
    )
}

/// Owns everything a [`PipelineContext`] borrows.
pub struct PluginEnv {
    pub holder: PluginServiceHolder<ScriptedDialect>,
    pub dialect: ScriptedDialect,
    pub parser: MockParser,
    pub core: Arc<CoreServicesContainer>,
    pub providers: ConnectionProviderManager<ScriptedDialect>,
    pub plugins: Vec<ConnectionPlugin>,
    pub props: Properties,
}

impl PluginEnv {
    /// An environment whose initial connection is `url_host`, with the dialect
    /// pinned to `dialect_code` so resolution never depends on the shared
    /// endpoint cache.
    ///
    /// `roles` scripts the answers to the host-role query, one per role
    /// verification: `true` reports a reader, `false` a writer.
    pub fn with_dialect(
        url_host: &str,
        dialect_code: &str,
        roles: impl IntoIterator<Item = bool>,
    ) -> Self {
        let mut props = Properties::new();
        props.set("host", url_host);
        props.set("port", TEST_PORT.to_string());
        props.set(property_definition::DIALECT.name, dialect_code);

        let service = PluginService::<ScriptedDialect>::new(
            props.clone(),
            format!("mock://{url_host}:{TEST_PORT}"),
            DatabaseFamily::Postgres,
            None,
        )
        .unwrap();

        let holder = PluginServiceHolder::Full(service);
        // The failover plugins read this to classify the endpoint the user dialled;
        // the real service has it filled in by the time any plugin runs.
        holder.set_initial_connection_host_spec(host(url_host, HostRole::Unknown));

        Self {
            holder,
            dialect: ScriptedDialect::with_roles(roles),
            parser: MockParser,
            core: Arc::new(CoreServicesContainer::new()),
            providers: ConnectionProviderManager::new(),
            plugins: vec![ConnectionPlugin::DefaultConnectionPlugin(
                DefaultConnectionPlugin::new(),
            )],
            props,
        }
    }

    /// An environment on a single-region Aurora PostgreSQL cluster.
    pub fn new(url_host: &str, roles: impl IntoIterator<Item = bool>) -> Self {
        Self::with_dialect(url_host, "aurora-pg", roles)
    }

    /// An environment on an Aurora Global Database (PostgreSQL).
    pub fn global(url_host: &str, roles: impl IntoIterator<Item = bool>) -> Self {
        Self::with_dialect(url_host, "global-aurora-pg", roles)
    }

    pub fn topology(self, hosts: Vec<HostSpec>) -> Self {
        self.holder.set_hosts(hosts);
        self
    }

    pub fn prop(mut self, name: &str, value: &str) -> Self {
        self.props.set(name, value);
        self
    }

    pub fn provider(self, provider: Arc<dyn HostListProvider>) -> Self {
        HostListProviderService::set_host_list_provider(self.holder.expect_full(), provider);
        self
    }

    /// Attach a live connection to `name`, as the open pipeline would have.
    ///
    /// The service reads transaction state off the attached wrapper, so
    /// `in_transaction` is the only way to make it report an open transaction.
    ///
    /// Async because it goes through the real `set_initial_connection`, which resets
    /// the session-state service behind its `tokio` mutex. The future must be awaited;
    /// dropping it unawaited compiles but attaches nothing.
    pub async fn connected(self, name: &str, role: HostRole, in_transaction: bool) -> Self {
        let wrapper = if in_transaction {
            MockWrapper::in_transaction()
        } else {
            MockWrapper::new()
        };
        self.holder
            .set_initial_connection(&self.plugins, wrapper, host(name, role), None)
            .await;
        self
    }

    /// How many scripted role answers are still unread. Zero means every scripted
    /// role verification happened; a full script means none did, which is how a
    /// test distinguishes "skipped the check" from "ran it and accepted".
    pub fn unread_roles(&self) -> usize {
        self.dialect.query_bool_script.lock().unwrap().len()
    }

    pub fn ctx(&self) -> PipelineContext<'_, ScriptedDialect, MockParser> {
        PipelineContext::new(
            self.props.clone(),
            &self.dialect,
            &self.parser,
            &self.holder,
            Arc::clone(&self.core),
            &self.providers,
            #[cfg(feature = "iam")]
            None,
        )
    }
}

/// What the terminal of the chain should do for one open attempt.
pub type OpenOutcome = Result<(), PluginError>;

/// Records the hosts the terminal was asked to connect to and replays a scripted
/// sequence of outcomes. Attempts past the end of the script succeed.
pub struct OpenLog {
    pub hosts: Mutex<Vec<String>>,
    pub outcomes: Mutex<VecDeque<OpenOutcome>>,
}

impl OpenLog {
    pub fn new(outcomes: impl IntoIterator<Item = OpenOutcome>) -> Arc<Self> {
        Arc::new(Self {
            hosts: Mutex::new(Vec::new()),
            outcomes: Mutex::new(outcomes.into_iter().collect()),
        })
    }

    pub fn always_ok() -> Arc<Self> {
        Self::new(Vec::new())
    }

    /// Every host the terminal was asked to connect to, in order.
    pub fn hosts(&self) -> Vec<String> {
        self.hosts.lock().unwrap().clone()
    }

    pub fn attempts(&self) -> usize {
        self.hosts.lock().unwrap().len()
    }
}

/// The terminal open function: what a plugin calls to delegate downstream.
pub fn terminal(log: Arc<OpenLog>) -> Box<OpenFunc<'static, ScriptedDialect>> {
    Box::new(move |host_spec: &HostSpec| {
        let host_name = host_spec.host.clone();
        let log = Arc::clone(&log);
        Box::pin(async move {
            log.hosts.lock().unwrap().push(host_name);
            match log.outcomes.lock().unwrap().pop_front() {
                Some(Err(error)) => Err(error),
                Some(Ok(())) | None => Ok(MockWrapper::new()),
            }
        }) as Pin<Box<dyn Future<Output = Result<MockWrapper, PluginError>> + Send>>
    })
}

/// A host list provider that answers a topology refresh with a fixed outcome and
/// records how it was called, so tests can drive the topology-wait path.
pub struct StagedProvider {
    after_wait: Result<Vec<HostSpec>, &'static str>,
    wait_calls: Mutex<Vec<(bool, u64)>>,
}

impl StagedProvider {
    /// A provider whose refresh resolves to `hosts`.
    pub fn fetching(hosts: Vec<HostSpec>) -> Arc<Self> {
        Arc::new(Self {
            after_wait: Ok(hosts),
            wait_calls: Mutex::new(Vec::new()),
        })
    }

    /// A provider whose bounded wait expires without a topology.
    pub fn expiring() -> Arc<Self> {
        Arc::new(Self {
            after_wait: Err("topology not updated in time"),
            wait_calls: Mutex::new(Vec::new()),
        })
    }

    /// The `(verify_writer, timeout_ms)` pairs the bounded wait was called with.
    pub fn wait_calls(&self) -> Vec<(bool, u64)> {
        self.wait_calls.lock().unwrap().clone()
    }

    fn outcome(&self) -> Result<Vec<HostSpec>, PluginError> {
        match &self.after_wait {
            Ok(hosts) => Ok(hosts.clone()),
            Err(message) => Err(PluginError::timeout(*message)),
        }
    }
}

#[async_trait::async_trait]
impl HostListProvider for StagedProvider {
    async fn refresh(&self, _props: &Properties) -> Result<Vec<HostSpec>, PluginError> {
        self.outcome()
    }

    async fn force_refresh(&self, _props: &Properties) -> Result<Vec<HostSpec>, PluginError> {
        self.outcome()
    }

    async fn force_refresh_with_timeout(
        &self,
        _props: &Properties,
        verify_writer: bool,
        timeout_ms: u64,
    ) -> Result<Option<Vec<HostSpec>>, PluginError> {
        self.wait_calls
            .lock()
            .unwrap()
            .push((verify_writer, timeout_ms));
        // An expired wait is reported as no topology, as the real providers do.
        match self.outcome() {
            Ok(hosts) => Ok(Some(hosts)),
            Err(PluginError::Timeout(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn cluster_id(&self) -> &str {
        "staged"
    }

    async fn get_current_topology(
        &self,
        _executor: &mut dyn QueryExecutor,
        _topology_utils: &dyn TopologyUtils,
    ) -> Result<Vec<HostSpec>, PluginError> {
        Ok(Vec::new())
    }
}
