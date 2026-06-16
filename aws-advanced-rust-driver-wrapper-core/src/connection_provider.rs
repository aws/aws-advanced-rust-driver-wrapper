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

//! Connection provider trait — abstracts how physical connections are obtained.
//!
//! The default implementation (`DriverConnectionProvider`, not yet implemented)
//! delegates directly to the `DriverDialect::create_client_wrapper`. Custom
//! implementations can route connections through internal pools
//! (`InternalPooledConnectionProvider`) or external pools.
//!
//! # Status
//!
//! Trait defined with TODOs for TICKET-017. Currently the `DriverDialect` is used
//! directly for connection creation. When pooling or custom routing is needed,
//! this trait will be integrated into `FullServiceContainer` and `PipelineContext`.

use crate::host_info::{HostRole, HostSpec};
use crate::plugins::connection_plugin::PluginError;
use crate::properties::Properties;

/// Abstracts physical connection creation and host selection.
///
/// Implementations handle how connections are obtained — whether directly from
/// the driver, from an internal connection pool, or from an external pool.
///
/// The `ConnectionProviderManager` (TODO: TICKET-017) will hold a default
/// provider (driver-based) and an optional effective provider (pool-based),
/// routing `connect` calls to whichever accepts the given host/protocol.
///
/// This trait is dyn-compatible (object-safe) so it can be stored as
/// `Arc<dyn ConnectionProvider>`.
// TODO(TICKET-017): Make this async-compatible. The `connect` method will need
// to return a future. Consider using `async_trait` or a boxed future return type.
pub trait ConnectionProvider: Send + Sync {
    /// Whether this provider can handle connections to the given host with
    /// the given properties.
    ///
    /// For the default `DriverConnectionProvider`, this always returns `true`.
    /// Pool-based providers may return `false` if they don't manage the given host.
    // TODO(TICKET-017): Implement in DriverConnectionProvider and pooled providers.
    fn accepts_url(&self, protocol: &str, host_spec: &HostSpec, props: &Properties) -> bool;

    /// Whether this provider supports the given host selection strategy.
    ///
    /// For example, a round-robin pool provider would accept `"roundRobin"` strategy
    /// while the default driver provider would not.
    // TODO(TICKET-017): Implement strategy support for pooled providers.
    fn accepts_strategy(&self, role: Option<HostRole>, strategy: &str) -> bool;

    /// Select a host from the given list using the specified strategy.
    ///
    /// Returns the selected `HostSpec` or an error if the strategy is unsupported
    /// or no suitable host is available.
    // TODO(TICKET-017): Implement host selection strategies (random, round-robin, etc.).
    fn get_host_spec_by_strategy(
        &self,
        hosts: &[HostSpec],
        role: Option<HostRole>,
        strategy: &str,
        props: &Properties,
    ) -> Result<HostSpec, PluginError>;

    /// Create a connection to the specified host.
    ///
    /// The default `DriverConnectionProvider` will delegate to
    /// `DriverDialect::create_client_wrapper`. Pool-based providers will check out
    /// a connection from their pool or create one if needed.
    ///
    /// The dialect and driver dialect are already available through the
    /// plugin service / service container, so they don't need to be passed here.
    // TODO(TICKET-017): This will be async. Return type will be something like:
    // `Pin<Box<dyn Future<Output = Result<Box<dyn ClientWrapper>, PluginError>> + Send + '_>>`
    // For now, left as a sync signature placeholder.
    fn connect(
        &self,
        host_spec: &HostSpec,
        props: &Properties,
    ) -> Result<(), PluginError>;

    /// A human-readable name identifying this provider (used for logging/diagnostics).
    fn target_name(&self) -> &str;
}
