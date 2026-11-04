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

//! Writer resolver seam — locates the writer host (and, from Stage 5, opens it).
//!
//! The `auto` variant uses [`TopologyWriterResolver`], which takes the writer from the
//! topology. The future `simple` variant resolves a configured write endpoint, and the
//! GDB variant adds Global Write Forwarding (where the current connection stays).

use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::pipeline_context::PipelineContext;

/// Internal contract every writer-resolver variant implements. Not part of the public
/// API: the enum [`WriterResolverSeam`] is the dispatch surface (mirrors the private
/// `Strategy` trait behind `HostSelector`). Each variant owns its own
/// `resolve_writer_host` body; the enum method just delegates.
pub(crate) trait WriterResolver {
    /// A human-readable name for logs and tests.
    fn name(&self) -> &'static str;

    /// Resolve the writer host to route writes to, or a `PluginError` when there is no
    /// writer. See [`WriterResolverSeam::resolve_writer_host`] for the semantics.
    //
    // TODO: return a `WriterResolution` (open the writer, or STAY for Global Write
    // Forwarding) instead of just the host, once GDB is implemented.
    fn resolve_writer_host<D, P>(
        &self,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<HostSpec, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static;
}

/// Enum-dispatched writer resolver.
///
/// Enum dispatch (rather than `Box<dyn WriterResolver>`) matches the house pattern used
/// by `HostSelector` and `ConnectionPlugin`. Each method delegates to the inner struct,
/// mirroring `DatabaseDialect`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriterResolverSeam {
    Topology(TopologyWriterResolver),
}

impl WriterResolverSeam {
    /// A human-readable name for logs and tests.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Topology(s) => s.name(),
        }
    }

    /// Resolve the writer host to route writes to. A topology with no writer is a
    /// `PluginError`: a write cannot be routed anywhere.
    pub fn resolve_writer_host<D, P>(
        &self,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<HostSpec, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        match self {
            Self::Topology(s) => s.resolve_writer_host(ctx),
        }
    }
}

/// Topology-based writer resolver used by the `auto` variant.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TopologyWriterResolver;

impl WriterResolver for TopologyWriterResolver {
    fn name(&self) -> &'static str {
        "TopologyWriterResolver"
    }

    fn resolve_writer_host<D, P>(
        &self,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<HostSpec, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        ctx.plugin_service.writer().ok_or_else(|| {
            PluginError::configuration("No writer host is available in the topology.")
        })
    }
}
