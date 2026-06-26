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

use crate::database_dialect::DatabaseDialect;
use crate::host_info::HostSpec;
use crate::exceptions::plugin_error::PluginError;
use crate::properties::Properties;

/// Interface for plugins to access shared connection state.
///
/// Mirrors Java's `PluginService`. Methods take `&self` — the implementor
/// uses interior mutability (Mutex) for mutable state.
pub trait PluginServiceTrait: Send + Sync {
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

    // TODO: fn accepts_strategy(role, strategy) -> bool
    // TODO: fn get_host_spec_by_strategy(role, strategy) -> Result<HostSpec, ...>
    // TODO: fn set_availability(host: &HostSpec, availability: HostAvailability)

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

    /// Classify whether a SQL state code represents a network error
    /// using the current dialect's exception handler.
    fn is_network_error(&self, sql_state: &str) -> bool;

    /// Classify whether a SQL state code represents a login error
    /// using the current dialect's exception handler.
    fn is_login_error(&self, sql_state: &str) -> bool;

    /// Convenience: classify a PluginError as a network error.
    /// Extracts ErrorInfo from the Driver variant and classifies.
    fn is_network_error_from_plugin_error(&self, error: &PluginError) -> bool;

    /// Convenience: classify a PluginError as a login error.
    fn is_login_error_from_plugin_error(&self, error: &PluginError) -> bool;

    // -- Session state --

    // TODO: fn session_state_service() -> &dyn SessionStateService
}
