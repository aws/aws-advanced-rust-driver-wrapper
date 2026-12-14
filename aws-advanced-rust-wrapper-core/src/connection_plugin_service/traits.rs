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

//! PluginServiceTrait — the interface plugins use to access shared connection state.
//!
//! All plugins interact with connection state, host topology, dialect, and properties
//! through this trait rather than the concrete PluginService struct.

use crate::ConnectionPlugin;
use crate::HostAvailability;
use crate::client_wrapper::TransactionState;
use crate::connection_plugin_service::ConnectionSwitchResult;
use crate::connection_props::ConnectionStringParser;
use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::DriverDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::Error;
use crate::errors::error_handler::ErrorCategory;
use crate::host_info::{HostAvailabilityStrategy, HostRole, HostSpec, HostSpecBuilder};
use crate::host_list_provider::traits::HostListProvider;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::PluginType;
use crate::properties::Properties;
use crate::states::session_state_service::SessionStateService;
use std::sync::Arc;

/// Interface for plugins to access shared connection state.
///
/// Methods take `&self` — the implementor uses interior mutability (Mutex)
/// for mutable state.
pub(crate) trait PluginServiceTrait<D>: Send + Sync {
    // -- Connection state --

    fn current_host(&self) -> Option<HostSpec>;
    fn set_current_host(&self, host: HostSpec);

    /// The host the open pipeline actually routed the connection to.
    ///
    /// A plugin may replace the host it was asked to connect to (for example, an
    /// endpoint from the connection URL substituted with an instance endpoint from
    /// the topology). The plugin records the host it settled on here so the caller
    /// of the open pipeline registers the connection against the real host rather
    /// than the requested one.
    fn routed_host_spec(&self) -> Option<HostSpec>;

    /// Record the host the open pipeline routed the connection to, or clear the record
    /// with `None` once the connection has been registered against that host.
    fn set_routed_host_spec(&self, host_spec: Option<HostSpec>);

    /// Establish a new connection to the given host through the plugin chain.
    #[allow(async_fn_in_trait)]
    async fn connect<P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        skip: Option<PluginType>,
    ) -> Result<D::Wrapper, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static;

    /// Swap the connection borrowed by the running pipeline for a new one,
    /// notifying plugins of the change and deciding the fate of the old connection.
    ///
    /// `current` is the wrapper the pipeline is carrying. It is replaced in place,
    /// so the rest of the chain runs on the new connection and the pipeline stores
    /// it back into the service when it finishes. It is `None` when the failed
    /// call already closed its connection, so there is no old connection to
    /// dispose of.
    #[allow(async_fn_in_trait)]
    async fn set_current_connection(
        &self,
        plugins: &[ConnectionPlugin],
        current: &mut Option<D::Wrapper>,
        new_wrapper: D::Wrapper,
        new_host: HostSpec,
        skip: Option<PluginType>,
    ) -> ConnectionSwitchResult<D>
    where
        D: DriverDialect + 'static;

    // -- Session state --

    /// Run `f` against the session-state service and return its result.
    ///
    /// The service is held only for the duration of `f`, which is synchronous, so the
    /// async transfer methods stay internal to [`set_current_connection`]. Returns
    /// `None` when this service tracks no session state (monitor connections).
    ///
    /// [`set_current_connection`]: Self::set_current_connection
    #[allow(async_fn_in_trait)]
    async fn with_session_state_service<R, F>(&self, f: F) -> Option<R>
    where
        F: FnOnce(&mut dyn SessionStateService) -> R + Send,
        R: Send;

    // -- Host topology --

    /// All hosts in the cluster, unfiltered.
    fn all_hosts(&self) -> Vec<HostSpec>;

    /// Allowed hosts in the cluster. Certain hosts may be disallowed (e.g. hosts
    /// outside a custom endpoint) and are excluded here.
    fn hosts(&self, core_services: &CoreServicesContainer) -> Vec<HostSpec>;

    fn set_hosts(&self, hosts: Vec<HostSpec>);
    fn writer(&self) -> Option<HostSpec>;
    fn readers(&self) -> Vec<HostSpec>;

    /// The host list provider currently in use, if one has been set.
    fn host_list_provider(&self) -> Option<Arc<dyn HostListProvider>>;

    /// Construct a [`HostSpecBuilder`] pre-configured with the host availability
    /// strategy derived from the connection properties.
    fn host_spec_builder(&self) -> HostSpecBuilder {
        let strategy = HostAvailabilityStrategy::from_properties(&self.props())
            .unwrap_or(HostAvailabilityStrategy::Simple);
        HostSpecBuilder::new().availability_strategy(strategy)
    }

    // -- Host selection by strategy --

    fn accepts_strategy<P>(
        &self,
        plugins: &[ConnectionPlugin],
        role: Option<&HostRole>,
        strategy: &str,
        ctx: &PipelineContext<'_, D, P>,
    ) -> bool
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static;

    fn get_host_spec_by_strategy_from_hosts<P>(
        &self,
        plugins: &[ConnectionPlugin],
        hosts: &[HostSpec],
        role: Option<&HostRole>,
        strategy: &str,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<HostSpec, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static;

    fn set_availability(
        &self,
        plugins: &[ConnectionPlugin],
        host: &HostSpec,
        availability: HostAvailability,
    );

    // -- Dialect --

    fn dialect(&self) -> DatabaseDialect;

    /// Whether the dialect has been confirmed against a live connection.
    fn is_dialect_confirmed(&self) -> bool;

    // -- Properties --

    fn props(&self) -> Properties;
    fn original_url(&self) -> &str;

    // -- Transaction state --

    /// Transaction state of the current connection, read from its wrapper.
    /// `None` when no connection is attached.
    fn transaction_state(&self) -> TransactionState;

    /// Set the current connection's transaction state. A no-op when no
    /// connection is attached.
    fn set_transaction_state(&self, state: TransactionState);

    // -- Error classification --

    /// Classify a SQL state code into an [`ErrorCategory`] using the current dialect's
    /// error handler.
    fn classify_error(&self, sql_state: &str, error_code: Option<u32>) -> ErrorCategory;

    /// Convenience: classify an Error into an [`ErrorCategory`].
    /// Extracts ErrorInfo from the Driver variant and classifies.
    fn classify_wrapper_error(&self, error: &Error) -> ErrorCategory;

    /// Whether the error is a network error for the current dialect, even if it
    /// is also in another category. An error without a SQL state is not.
    fn is_network_error(&self, error: &Error) -> bool {
        let info = error.error_info();
        info.sql_state.as_deref().is_some_and(|sql_state| {
            crate::error_manager::is_network_error(self.dialect(), sql_state, info.error_code)
        })
    }

    /// Whether the error is a login error for the current dialect, even if it
    /// is also in another category. An error without a SQL state is not.
    fn is_login_error(&self, error: &Error) -> bool {
        let info = error.error_info();
        info.sql_state.as_deref().is_some_and(|sql_state| {
            crate::error_manager::is_login_error(self.dialect(), sql_state, info.error_code)
        })
    }

    /// Whether the error is a read-only error for the current dialect. An error
    /// without a SQL state is not.
    fn is_read_only_error(&self, error: &Error) -> bool {
        let info = error.error_info();
        info.sql_state.as_deref().is_some_and(|sql_state| {
            crate::error_manager::is_read_only_error(self.dialect(), sql_state, info.error_code)
        })
    }

    // -- Connection identification --

    /// Determine the role (Writer or Reader) of the host backing the given
    /// connection by running the dialect's host-role query.
    #[allow(async_fn_in_trait)]
    async fn get_host_role(&self, executor: &mut dyn QueryExecutor) -> Result<HostRole, Error>;

    /// Identify which host in the topology the given connection is connected to.
    ///
    /// Queries the server identity via the dialect and matches it against the
    /// topology from the host list provider.
    ///
    /// Returns `None` if the host cannot be identified (e.g., dialect returns no ID,
    /// or the host isn't in the current topology).
    #[allow(async_fn_in_trait)]
    async fn identify_connection(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<Option<HostSpec>, Error>;

    #[allow(async_fn_in_trait)]
    async fn refresh_host_list(
        &self,
        plugins: &[ConnectionPlugin],
        props: &Properties,
    ) -> Result<(), Error>;
}
