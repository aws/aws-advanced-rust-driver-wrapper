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

//! Connection plugin factory trait — creates `ConnectionPlugin` instances.
//!
//! Each plugin code in the [`PluginRegistry`](super::plugin_registry::PluginRegistry)
//! maps to a `ConnectionPluginFactory` implementation that knows how to construct
//! the corresponding plugin.
//!
//! Plugins no longer receive a build-time context. All services are accessed at
//! call time through [`PipelineContext`](crate::pipeline_context::PipelineContext).

use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::plugins::connection_plugin::{ConnectionPlugin, PluginError};

/// Factory trait for creating [`ConnectionPlugin`] instances.
///
/// Generic over `D: DriverDialect` and `P: ConnectionStringParser` to produce
/// plugins for any supported database driver and parser combination.
/// The trait is object-safe (no generic methods, no `Self` in return
/// position) so that it can be stored as `Box<dyn ConnectionPluginFactory<D, P>>`
/// in the plugin registry.
///
/// # Thread Safety
///
/// Factories must be `Send + Sync` to allow sharing across threads (e.g., via
/// `Arc<PluginRegistry<D, P>>`).
pub trait ConnectionPluginFactory<D: DriverDialect + std::fmt::Debug + 'static, P: ConnectionStringParser + 'static>: Send + Sync {
    /// Create a new plugin instance.
    ///
    /// Plugins are constructed without context — all services are available at
    /// call time through `PipelineContext`. This keeps plugins lightweight and
    /// avoids `Arc` proliferation.
    ///
    /// # Errors
    ///
    /// Returns a [`PluginError`] if the plugin cannot be instantiated.
    fn create_plugin(&self) -> Result<Box<dyn ConnectionPlugin<D, P>>, PluginError>;
}
