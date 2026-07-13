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
//! Mirrors Java's PluginService interface. All plugins interact with connection state,
//! host topology, dialect, and properties through this trait rather than the concrete
//! PluginService struct.

use crate::ConnectionPlugin;
use crate::HostAvailability;
use crate::connection_props::ConnectionStringParser;
use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::DriverDialect;
use crate::errors::error_handler::ErrorCategory;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostRole, HostSpec};
use crate::pipeline_context::PipelineContext;
use crate::properties::Properties;

/// Interface for plugins to access shared connection state.
///
/// Mirrors Java's `PluginService`. Methods take `&self` — the implementor
/// uses interior mutability (Mutex) for mutable state.
pub trait PluginServiceTrait<D>: Send + Sync {
    // -- Connection state --

    fn current_host(&self) -> Option<HostSpec>;
    fn set_current_host(&self, host: HostSpec);

    // TODO: fn set_current_connection(...) — notify plugins of connection change
    // TODO: fn connect(host, props) -> Result<...> — establish connection via plugin chain
    // TODO: fn force_connect(host, props) -> Result<...> — bypass custom connection providers

    // -- Host topology --

    fn hosts(&self) -> Vec<HostSpec>;
    fn set_hosts(&self, hosts: Vec<HostSpec>);
    fn writer(&self) -> Option<HostSpec>;
    fn readers(&self) -> Vec<HostSpec>;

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

    fn get_host_spec_by_strategy<P>(
        &self,
        plugins: &[ConnectionPlugin],
        role: Option<&HostRole>,
        strategy: &str,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<HostSpec, PluginError>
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
    ) -> Result<HostSpec, PluginError>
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

    // TODO: fn is_dialect_confirmed() -> bool
    // TODO: fn update_dialect(connection) — confirm/update dialect after connecting
    // TODO: fn driver_dialect() -> ...

    // -- Properties --

    fn props(&self) -> Properties;
    fn original_url(&self) -> &str;

    // -- Transaction state --

    fn is_in_transaction(&self) -> bool;

    // TODO: fn set_in_transaction(bool)

    // -- Error classification --

    /// Classify a SQL state code into an [`ErrorCategory`] using the current dialect's
    /// error handler.
    fn classify_error(&self, sql_state: &str, error_code: Option<u32>) -> ErrorCategory;

    /// Convenience: classify a PluginError into an [`ErrorCategory`].
    /// Extracts ErrorInfo from the Driver variant and classifies.
    fn classify_plugin_error(&self, error: &PluginError) -> ErrorCategory;

    // -- Session state --

    // TODO: fn session_state_service() -> &dyn SessionStateService
}
