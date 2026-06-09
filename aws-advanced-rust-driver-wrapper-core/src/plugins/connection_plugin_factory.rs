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

//! Connection plugin factory trait — creates `ConnectionPlugin` instances from
//! configuration and shared services.
//!
//! Each plugin code in the [`PluginRegistry`](super::plugin_registry::PluginRegistry)
//! maps to a `ConnectionPluginFactory` implementation that knows how to construct
//! the corresponding plugin. The factory receives a [`PluginContext`] containing
//! all services and configuration needed to produce a fully-configured plugin instance.

use crate::driver_dialect::DriverDialect;
use crate::plugin_context::PluginContext;
use crate::plugins::connection_plugin::{ConnectionPlugin, PluginError};

/// Factory trait for creating [`ConnectionPlugin`] instances.
///
/// Generic over `D: DriverDialect` to produce plugins for any supported database
/// driver. The trait is object-safe (no generic methods, no `Self` in return
/// position) so that it can be stored as `Box<dyn ConnectionPluginFactory<D>>`
/// in the plugin registry.
///
/// # Thread Safety
///
/// Factories must be `Send + Sync` to allow sharing across threads (e.g., via
/// `Arc<PluginRegistry<D>>`).
pub trait ConnectionPluginFactory<D: DriverDialect + std::fmt::Debug + 'static>: Send + Sync {
    /// Create a new plugin instance.
    ///
    /// # Arguments
    ///
    /// * `ctx` — plugin context containing all services and configuration
    ///   the plugin needs. Plugins should clone `Arc`s for services they use.
    ///
    /// # Errors
    ///
    /// Returns a [`PluginError`] if the plugin cannot be instantiated (e.g.,
    /// missing required configuration, resource allocation failure).
    fn create_plugin(
        &self,
        ctx: &PluginContext<D>,
    ) -> Result<Box<dyn ConnectionPlugin<D>>, PluginError>;
}
