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

//! Topology refresher seam — refreshes the cached topology before a switch.
//!
//! The `auto` variant uses [`TopologyRefresherImpl`] (a real refresh against the host
//! list provider).

use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostRole, HostSpec};
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::ConnectionPlugin;

/// The outcome of a topology refresh: the confirmed [`Writer`](RefreshOutcome::Writer)
/// host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefreshOutcome {
    /// Topology was refreshed and this is its writer host.
    Writer(HostSpec),
}

/// Internal contract every topology-refresher variant implements. Not part of the
/// public API: the enum [`TopologyRefresherSeam`] is the dispatch surface (mirrors the
/// private `Strategy` trait behind `HostSelector`). Each variant owns its own `refresh`
/// body; the enum method just delegates.
pub(crate) trait TopologyRefresher {
    /// Refresh the cached topology before a routing decision and return its
    /// [`RefreshOutcome`]. See [`TopologyRefresherSeam::refresh`] for the semantics.
    #[allow(async_fn_in_trait)]
    async fn refresh<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<RefreshOutcome, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static;
}

/// Enum-dispatched topology refresher.
///
/// Enum dispatch (rather than `Box<dyn TopologyRefresher>`) matches the house pattern
/// used by `HostSelector` and `ConnectionPlugin`. Each method delegates to the inner
/// struct, mirroring `DatabaseDialect`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopologyRefresherSeam {
    Topology(TopologyRefresherImpl),
}

impl TopologyRefresherSeam {
    /// Refresh the cached topology before a routing decision.
    ///
    /// The topology-backed variant does a plain host-list refresh (a refresh error is
    /// swallowed), then requires a non-empty host list containing a writer — both
    /// conditions are hard errors otherwise — and returns the writer host for the engine
    /// to record. The role being switched to is irrelevant: a writer is required even for
    /// a reader switch.
    pub async fn refresh<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<RefreshOutcome, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        match self {
            Self::Topology(s) => s.refresh(plugins, ctx).await,
        }
    }
}

/// Topology-backed refresher used by the `auto` variant.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TopologyRefresherImpl;

impl TopologyRefresher for TopologyRefresherImpl {
    async fn refresh<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<RefreshOutcome, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        // Refresh the host list; a refresh failure is non-fatal (the provider may not
        // depend on the current connection, and a stale list may still have a writer).
        let props = ctx.props();
        if let Err(error) = ctx.plugin_service.refresh_host_list(plugins, &props).await {
            log::debug!("[RwSplit] topology refresh failed (ignored): {error}");
        }

        let hosts = ctx.plugin_service.hosts(&ctx.core_services);
        if hosts.is_empty() {
            return Err(PluginError::configuration(
                "read/write splitting: host list is empty after refresh",
            ));
        }

        match hosts.into_iter().find(|h| h.role == HostRole::Writer) {
            Some(writer) => Ok(RefreshOutcome::Writer(writer)),
            None => Err(PluginError::configuration(
                "read/write splitting: no writer found in the host list",
            )),
        }
    }
}
