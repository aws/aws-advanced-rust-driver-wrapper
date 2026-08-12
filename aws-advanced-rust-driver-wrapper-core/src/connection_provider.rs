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

//! Connection provider abstraction — how physical connections are obtained.
//!
//! The default implementation (`DriverConnectionProvider`) delegates directly to
//! `DriverDialect::create_client_wrapper` and host selection to `HostSelector`.
//! Non-default implementations (e.g. an internal connection pool) can route
//! connections through pooled or external sources.
//!
//! Provider resolution lives on `PluginService`: it uses a configured non-default
//! provider when present and it accepts the URL, otherwise falls back to the
//! default `DriverConnectionProvider`. `force_open_connection` always uses the
//! default, bypassing any non-default provider.

pub mod driver_connection_provider;
pub mod manager;

use std::future::Future;
use std::pin::Pin;

use crate::client_wrapper::ClientWrapper;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostRole, HostSpec};
use crate::properties::Properties;

pub use driver_connection_provider::DriverConnectionProvider;
pub use manager::ConnectionProviderManager;

/// Boxed future returned by [`ConnectionProvider::connect`].
///
/// Enables dyn-compatibility of the [`ConnectionProvider`] trait while supporting
/// async connection creation.
pub type ConnectFuture<'a, W> = Pin<Box<dyn Future<Output = Result<W, PluginError>> + Send + 'a>>;

/// Abstracts physical connection creation and host selection strategy support.
///
/// Implementations handle how connections are obtained — directly from the driver,
/// from an internal connection pool, or from a user-supplied external pool.
///
/// Generic over `D: DriverDialect` so the default provider can reach the dialect's
/// connection factory; connections themselves are returned as a driver-agnostic
/// `Box<dyn ClientWrapper>`.
pub trait ConnectionProvider<D: DriverDialect>: Send + Sync {
    /// Whether this provider can handle connections to the given host.
    ///
    /// The default `DriverConnectionProvider` always returns true.
    /// Pool-based providers may return false if they don't manage the given host.
    fn accepts_url(&self, protocol: &str, host_spec: &HostSpec, props: &Properties) -> bool;

    /// Whether this provider supports the given host selection strategy.
    fn accepts_strategy(&self, role: Option<HostRole>, strategy: &str) -> bool;

    /// Select a host from the given list using the specified strategy.
    ///
    /// Returns the selected `HostSpec` or an error if the strategy is unsupported
    /// or no suitable host is available.
    fn get_host_spec_by_strategy(
        &self,
        hosts: &[HostSpec],
        role: Option<HostRole>,
        strategy: &str,
        props: &Properties,
    ) -> Result<HostSpec, PluginError>;

    /// Create a connection to the specified host.
    ///
    /// Returns a boxed future resolving to `Result<Box<dyn ClientWrapper>, PluginError>`.
    fn connect<'a>(
        &'a self,
        host_spec: &'a HostSpec,
        props: &'a Properties,
    ) -> ConnectFuture<'a, Box<dyn ClientWrapper>>;

    /// A human-readable name identifying this provider (for logging/diagnostics).
    fn target_name(&self) -> &str;
}
