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

//! PluginServiceRef — the plugin service view carried by `PipelineContext`.
//!
//! `PluginServiceTrait` has methods generic over the connection-string parser
//! (`connect<P>`, `accepts_strategy<P>`, ...), so it is not object-safe and
//! cannot be used as `&dyn PluginServiceTrait`. Since the set of implementors is
//! closed — the full per-connection [`PluginService`] and the monitor-facing
//! [`PartialPluginService`] — a borrowing enum gives the same "either service"
//! flexibility with static dispatch and no viral generic on `PipelineContext`.
//!
//! Variants hold shared references, so the enum is `Copy` and threads through
//! the pipeline as cheaply as the plain `&PluginService` it replaces.

use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::DriverDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostAvailability, HostSpec};
use crate::partial_plugin_service::PartialPluginService;
use crate::plugin_service::PluginService;
use crate::plugin_service_trait::PluginServiceTrait;
use crate::plugins::connection_plugin::ConnectionPlugin;
use std::future::Future;

/// Produce a [`PluginServiceRef`] borrowing `self`.
///
/// Implemented by both plugin service kinds so a container generic over the
/// service type can build a pipeline context without knowing which concrete
/// service it holds.
pub trait AsPluginServiceRef<D: DriverDialect> {
    fn as_plugin_service_ref(&self) -> PluginServiceRef<'_, D>;
}

impl<D: DriverDialect> AsPluginServiceRef<D> for PluginService<D> {
    fn as_plugin_service_ref(&self) -> PluginServiceRef<'_, D> {
        PluginServiceRef::Full(self)
    }
}

impl<D: DriverDialect> AsPluginServiceRef<D> for PartialPluginService {
    fn as_plugin_service_ref(&self) -> PluginServiceRef<'_, D> {
        PluginServiceRef::Partial(self)
    }
}

/// A borrowed plugin service usable inside `PipelineContext`: either the full
/// per-connection service or a monitor's partial service.
///
/// Only the methods the pipeline actually invokes through the context are
/// exposed here. Methods that are meaningful only for the full service
/// (`protocol`, `update_dialect`, `with_client_wrapper_async`) panic on the
/// `Partial` arm — monitors never drive the execute pipeline or confirm the
/// dialect, mirroring the connection-only methods that already panic on
/// [`PartialPluginService`].
pub enum PluginServiceRef<'a, D: DriverDialect> {
    /// Full per-connection service; owns the client wrapper.
    Full(&'a PluginService<D>),
    /// Stripped-down service for monitors; no client wrapper or execute pipeline.
    Partial(&'a PartialPluginService),
}

// Manual Copy/Clone: `#[derive]` would wrongly require `D: Copy`, but the enum
// only ever holds shared references, which are always `Copy`.
impl<D: DriverDialect> Clone for PluginServiceRef<'_, D> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<D: DriverDialect> Copy for PluginServiceRef<'_, D> {}

impl<D: DriverDialect + 'static> PluginServiceRef<'_, D> {
    /// Driver protocol string used for connection-provider URL acceptance checks.
    pub fn protocol(&self) -> &'static str {
        match self {
            Self::Full(p) => p.protocol(),
            Self::Partial(_) => {
                panic!("PluginServiceRef::Partial: protocol() is not supported for monitors")
            }
        }
    }

    /// The current database dialect.
    pub fn dialect(&self) -> DatabaseDialect {
        match self {
            Self::Full(p) => PluginServiceTrait::<D>::dialect(*p),
            Self::Partial(p) => PluginServiceTrait::<D>::dialect(*p),
        }
    }

    /// Whether the dialect has been confirmed against a live connection.
    pub fn is_dialect_confirmed(&self) -> bool {
        match self {
            Self::Full(p) => PluginServiceTrait::<D>::is_dialect_confirmed(*p),
            Self::Partial(p) => PluginServiceTrait::<D>::is_dialect_confirmed(*p),
        }
    }

    /// Set host availability, notifying subscribed plugins of any change.
    pub fn set_availability(
        &self,
        plugins: &[ConnectionPlugin],
        host: &HostSpec,
        availability: HostAvailability,
    ) {
        match self {
            Self::Full(p) => {
                PluginServiceTrait::<D>::set_availability(*p, plugins, host, availability)
            }
            Self::Partial(p) => {
                PluginServiceTrait::<D>::set_availability(*p, plugins, host, availability)
            }
        }
    }

    /// Confirm or upgrade the dialect by probing the live connection.
    pub async fn update_dialect(
        &self,
        plugins: &[ConnectionPlugin],
        executor: &mut impl QueryExecutor,
    ) -> Result<(), PluginError> {
        match self {
            Self::Full(p) => p.update_dialect(plugins, executor).await,
            Self::Partial(_) => {
                panic!("PluginServiceRef::Partial: update_dialect() is not supported for monitors")
            }
        }
    }

    /// Run an async closure with owned ownership of the client wrapper, taking it
    /// out of the service and restoring it afterwards.
    pub async fn with_client_wrapper_async<F, Fut, R>(&self, f: F) -> Option<R>
    where
        F: FnOnce(D::Wrapper) -> Fut,
        Fut: Future<Output = (D::Wrapper, R)>,
    {
        match self {
            Self::Full(p) => p.with_client_wrapper_async(f).await,
            Self::Partial(_) => panic!(
                "PluginServiceRef::Partial: with_client_wrapper_async() is not supported for monitors"
            ),
        }
    }
}
