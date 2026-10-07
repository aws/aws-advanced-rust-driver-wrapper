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

//! Plugin service — the interface plugins use to access shared connection state.
//!
//! This module root defines [`PluginServiceHolder`], the owning enum that the
//! service container holds. Submodules provide the concrete implementations:
//!
//! - [`full`] — the full per-connection [`PluginService`].
//! - [`partial`] — the monitor-facing [`PartialPluginService`].
//! - [`traits`] — the [`PluginServiceTrait`] interface both implement.

pub mod full;
pub mod partial;
pub mod traits;

pub use full::{ConnectionSwitchResult, PluginService};
pub use partial::PartialPluginService;
pub use traits::PluginServiceTrait;

use crate::connection_props::ConnectionStringParser;
use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::DriverDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::error_handler::ErrorCategory;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostAvailability, HostRole, HostSpec, HostSpecBuilder};
use crate::host_list_provider::traits::HostListProvider;
use crate::host_list_provider::HostListProviderService;
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager::PluginChain;
use crate::plugins::connection_plugin::{ConnectionPlugin, PluginType};
use crate::properties::Properties;
use std::future::Future;
use std::sync::Arc;

/// An owned plugin service: either the full per-connection service or a
/// monitor's partial service.
pub enum PluginServiceHolder<D: DriverDialect> {
    /// Full per-connection service; owns the client wrapper.
    Full(PluginService<D>),
    /// Stripped-down service for monitors; no client wrapper or execute pipeline.
    Partial(PartialPluginService),
}

impl<D: DriverDialect> PluginServiceHolder<D> {
    /// Borrow the inner full [`PluginService`].
    ///
    /// Only valid on the `Full` variant. Used by the standard-connection builder,
    /// which owns a `Full` holder and needs the full service's inherent setup
    /// methods (topology refresh, connection registration) that monitors lack.
    pub(crate) fn expect_full(&self) -> &PluginService<D> {
        match self {
            Self::Full(p) => p,
            Self::Partial(_) => {
                panic!("PluginServiceHolder::Partial: expected the full PluginService")
            }
        }
    }
}

impl<D: DriverDialect> std::fmt::Debug for PluginServiceHolder<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Full(p) => p.fmt(f),
            Self::Partial(p) => p.fmt(f),
        }
    }
}

// ─── Delegation macros ───────────────────────────────────────────────────────

/// Delegate a [`PluginServiceTrait<D>`] method to whichever service the holder
/// carries. Both variants implement the trait, so both arms are identical calls.
macro_rules! delegate_trait {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            Self::Full(p) => PluginServiceTrait::<D>::$method(p $(, $arg)*),
            Self::Partial(p) => PluginServiceTrait::<D>::$method(p $(, $arg)*),
        }
    };
}

/// Same as [`delegate_trait!`] but for async trait methods — appends `.await`.
macro_rules! delegate_trait_async {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            Self::Full(p) => PluginServiceTrait::<D>::$method(p $(, $arg)*).await,
            Self::Partial(p) => PluginServiceTrait::<D>::$method(p $(, $arg)*).await,
        }
    };
}

/// Delegate to an inherent method that only the full [`PluginService`] provides.
/// Monitors (`Partial`) have no client wrapper, so calling these is a caller bug.
macro_rules! full_only {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            Self::Full(p) => p.$method($($arg),*),
            Self::Partial(_) => panic!(concat!(
                "PluginServiceHolder::Partial: ",
                stringify!($method),
                "() is not supported for monitors"
            )),
        }
    };
}

/// Same as [`full_only!`] but for async methods — appends `.await`.
macro_rules! full_only_async {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            Self::Full(p) => p.$method($($arg),*).await,
            Self::Partial(_) => panic!(concat!(
                "PluginServiceHolder::Partial: ",
                stringify!($method),
                "() is not supported for monitors"
            )),
        }
    };
}

impl<D: DriverDialect + 'static> PluginServiceHolder<D> {
    // ─── Connection state (PluginServiceTrait) ───

    /// The current host the connection is attached to.
    pub fn current_host(&self) -> Option<HostSpec> {
        delegate_trait!(self, current_host)
    }

    /// Set the current host.
    pub fn set_current_host(&self, host: HostSpec) {
        delegate_trait!(self, set_current_host, host)
    }

    pub async fn refresh_host_list(
        &self,
        plugins: &[ConnectionPlugin],
        props: &Properties,
    ) -> Result<(), PluginError> {
        delegate_trait_async!(self, refresh_host_list, plugins, props)
    }

    pub async fn force_refresh_host_list(
        &self,
        plugins: &[ConnectionPlugin],
        props: &Properties,
    ) -> Result<bool, PluginError> {
        delegate_trait_async!(self, force_refresh_host_list, plugins, props)
    }

    pub async fn force_refresh_host_list_with_timeout(
        &self,
        plugins: &[ConnectionPlugin],
        props: &Properties,
        verify_writer: bool,
        timeout_ms: u64,
    ) -> Result<bool, PluginError> {
        delegate_trait_async!(
            self,
            force_refresh_host_list_with_timeout,
            plugins,
            props,
            verify_writer,
            timeout_ms
        )
    }

    pub fn take_client_wrapper(&self) -> Option<D::Wrapper> {
        delegate_trait!(self, take_client_wrapper)
    }

    /// Establish a new connection to the given host through the plugin chain.
    pub async fn connect<P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        skip: Option<PluginType>,
    ) -> Result<D::Wrapper, PluginError>
    where
        P: ConnectionStringParser + 'static,
    {
        delegate_trait_async!(self, connect, plugins, host_spec, ctx, skip)
    }

    /// Establish a new connection bypassing custom connection providers.
    pub async fn force_connect<P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        skip: Option<PluginType>,
    ) -> Result<D::Wrapper, PluginError>
    where
        P: ConnectionStringParser + 'static,
    {
        delegate_trait_async!(self, force_connect, plugins, host_spec, ctx, skip)
    }

    /// Swap the current physical connection for a new one, notifying plugins of
    /// the change and deciding the fate of the old connection.
    pub fn set_current_connection(
        &self,
        plugins: &[ConnectionPlugin],
        new_wrapper: D::Wrapper,
        new_host: HostSpec,
        skip: Option<PluginType>,
    ) -> ConnectionSwitchResult<D> {
        delegate_trait!(
            self,
            set_current_connection,
            plugins,
            new_wrapper,
            new_host,
            skip
        )
    }

    // ─── Host topology (PluginServiceTrait) ───

    /// All hosts in the cluster, unfiltered.
    pub fn all_hosts(&self) -> Vec<HostSpec> {
        delegate_trait!(self, all_hosts)
    }

    /// Allowed hosts in the cluster (disallowed hosts excluded).
    pub fn hosts(&self, core_services: &CoreServicesContainer) -> Vec<HostSpec> {
        delegate_trait!(self, hosts, core_services)
    }

    /// Replace the cluster host list.
    pub fn set_hosts(&self, hosts: Vec<HostSpec>) {
        delegate_trait!(self, set_hosts, hosts)
    }

    /// The current writer, if any.
    pub fn writer(&self) -> Option<HostSpec> {
        delegate_trait!(self, writer)
    }

    /// The current readers.
    pub fn readers(&self) -> Vec<HostSpec> {
        delegate_trait!(self, readers)
    }

    /// The host list provider currently in use, if one has been set.
    pub fn host_list_provider(&self) -> Option<Arc<dyn HostListProvider>> {
        delegate_trait!(self, host_list_provider)
    }

    /// Construct a [`HostSpecBuilder`] pre-configured from the connection properties.
    pub fn host_spec_builder(&self) -> HostSpecBuilder {
        delegate_trait!(self, host_spec_builder)
    }

    // ─── Host selection by strategy (PluginServiceTrait) ───

    /// Whether the given role/strategy pair is supported for host selection.
    pub fn accepts_strategy<P>(
        &self,
        plugins: &[ConnectionPlugin],
        role: Option<&HostRole>,
        strategy: &str,
        ctx: &PipelineContext<'_, D, P>,
    ) -> bool
    where
        P: ConnectionStringParser + 'static,
    {
        delegate_trait!(self, accepts_strategy, plugins, role, strategy, ctx)
    }

    /// Select a host with the given role using the given strategy.
    pub fn get_host_spec_by_strategy<P>(
        &self,
        plugins: &[ConnectionPlugin],
        role: Option<&HostRole>,
        strategy: &str,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<HostSpec, PluginError>
    where
        P: ConnectionStringParser + 'static,
    {
        delegate_trait!(
            self,
            get_host_spec_by_strategy,
            plugins,
            role,
            strategy,
            ctx
        )
    }

    /// Select a host with the given role from an explicit host list.
    pub fn get_host_spec_by_strategy_from_hosts<P>(
        &self,
        plugins: &[ConnectionPlugin],
        hosts: &[HostSpec],
        role: Option<&HostRole>,
        strategy: &str,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<HostSpec, PluginError>
    where
        P: ConnectionStringParser + 'static,
    {
        delegate_trait!(
            self,
            get_host_spec_by_strategy_from_hosts,
            plugins,
            hosts,
            role,
            strategy,
            ctx
        )
    }

    /// Set host availability, notifying subscribed plugins of any change.
    pub fn set_availability(
        &self,
        plugins: &[ConnectionPlugin],
        host: &HostSpec,
        availability: HostAvailability,
    ) {
        delegate_trait!(self, set_availability, plugins, host, availability)
    }

    // ─── Dialect (PluginServiceTrait) ───

    /// The current database dialect.
    pub fn dialect(&self) -> DatabaseDialect {
        delegate_trait!(self, dialect)
    }

    /// Whether the dialect has been confirmed against a live connection.
    pub fn is_dialect_confirmed(&self) -> bool {
        delegate_trait!(self, is_dialect_confirmed)
    }

    // ─── Properties (PluginServiceTrait) ───

    /// A snapshot of the current connection properties.
    pub fn props(&self) -> Properties {
        delegate_trait!(self, props)
    }

    /// The original connection URL.
    pub fn original_url(&self) -> &str {
        delegate_trait!(self, original_url)
    }

    // ─── Transaction state (PluginServiceTrait) ───

    /// Whether a transaction is currently in progress.
    pub fn is_in_transaction(&self) -> bool {
        delegate_trait!(self, is_in_transaction)
    }

    /// Explicitly set the in-transaction flag.
    pub fn set_in_transaction(&self, in_transaction: bool) {
        delegate_trait!(self, set_in_transaction, in_transaction)
    }

    /// The host spec the initial connection was (or will be) made to.
    pub fn initial_connection_host_spec(&self) -> Option<HostSpec> {
        match self {
            Self::Full(p) => HostListProviderService::initial_connection_host_spec(p),
            Self::Partial(p) => HostListProviderService::initial_connection_host_spec(p),
        }
    }

    /// Record the host spec the initial connection resolved to.
    pub fn set_initial_connection_host_spec(&self, host_spec: HostSpec) {
        match self {
            Self::Full(p) => HostListProviderService::set_initial_connection_host_spec(p, host_spec),
            Self::Partial(p) => HostListProviderService::set_initial_connection_host_spec(p, host_spec),
        }
    }

    // ─── Error classification (PluginServiceTrait) ───

    /// Classify a SQL state code into an [`ErrorCategory`].
    pub fn classify_error(&self, sql_state: &str, error_code: Option<u32>) -> ErrorCategory {
        delegate_trait!(self, classify_error, sql_state, error_code)
    }

    /// Classify a [`PluginError`] into an [`ErrorCategory`].
    pub fn classify_plugin_error(&self, error: &PluginError) -> ErrorCategory {
        delegate_trait!(self, classify_plugin_error, error)
    }

    // ─── Connection identification (PluginServiceTrait) ───

    /// Determine the role (Writer or Reader) of the host backing the connection.
    pub async fn get_host_role(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<HostRole, PluginError> {
        delegate_trait_async!(self, get_host_role, executor)
    }

    /// Identify which host in the topology the connection is attached to.
    pub async fn identify_connection(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<Option<HostSpec>, PluginError> {
        delegate_trait_async!(self, identify_connection, executor)
    }

    // ─── Full-only inherent methods (monitors panic) ───

    /// Driver protocol string used for connection-provider URL acceptance checks.
    pub fn protocol(&self) -> &'static str {
        match self {
            Self::Full(p) => p.protocol(),
            Self::Partial(p) => {
                use crate::host_list_provider::HostListProviderService;
                let code = HostListProviderService::dialect(p).code();
                if code.contains("mysql") {
                    "mysql"
                } else {
                    "postgresql"
                }
            }
        }
    }

    /// Confirm or upgrade the dialect by probing the live connection.
    pub async fn update_dialect(
        &self,
        plugins: &[ConnectionPlugin],
        executor: &mut impl QueryExecutor,
        core_services: Arc<CoreServicesContainer>,
    ) -> Result<(), PluginError> {
        full_only_async!(self, update_dialect, plugins, executor, core_services)
    }

    /// Run a closure with `&mut D::Wrapper` for sync-only paths (e.g. `Drop`).
    pub fn with_client_wrapper_mut<F, R>(&self, f: F) -> Option<R>
    where
        F: FnOnce(&mut D::Wrapper) -> R,
    {
        full_only!(self, with_client_wrapper_mut, f)
    }

    /// Run an async closure with owned ownership of the client wrapper, taking it
    /// out of the service and restoring it afterwards.
    pub async fn with_client_wrapper_async<F, Fut, R>(&self, f: F) -> Option<R>
    where
        F: FnOnce(D::Wrapper) -> Fut,
        Fut: Future<Output = (D::Wrapper, R)>,
    {
        full_only_async!(self, with_client_wrapper_async, f)
    }
}
