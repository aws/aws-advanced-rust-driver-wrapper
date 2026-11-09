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

//! Reader resolver seam — selects a reader host (and, from Stage 5, opens it).
//!
//! The `auto` variant uses [`TopologyReaderResolver`], which selects a reader from the
//! topology using the configured `readerHostSelectorStrategy`. The future `simple`
//! variant resolves a configured read endpoint instead.

use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::host_info::{HostRole, HostSpec};
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::ConnectionPlugin;

/// The outcome of resolving a reader host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReaderResolution {
    /// A reader host was selected.
    Reader(HostSpec),
    /// No reader was available (single-host cluster, or no reader in the topology), so
    /// the writer host is used instead. Mirrors the JDBC writer-fallback behavior.
    WriterFallback(HostSpec),
    /// Neither a reader nor a writer could be found in the topology.
    None,
}

/// Internal contract every reader-resolver variant implements. Not part of the public
/// API: the enum [`ReaderResolverSeam`] is the dispatch surface (mirrors the private
/// `Strategy` trait behind `HostSelector`).
pub(crate) trait ReaderResolver {
    /// A human-readable name for logs and tests.
    fn name(&self) -> &'static str;

    // A parked reader whose host leaves the allowed host list is dropped at reuse time
    // by `RwSplitEngine::take_valid_cached`, so the resolver needs no cleanup hook.

    /// Whether a fresh reader is picked on every read (query-level load balancing)
    /// rather than reusing one sticky reader.
    // TODO(deferred): query-level load balancing is not implemented; this stays
    // `false` (sticky reader) until that feature lands.
    fn is_per_query(&self) -> bool {
        false
    }

    /// Resolve the reader host to route a read to. See
    /// [`ReaderResolverSeam::resolve_reader_host`] for the semantics.
    fn resolve_reader_host<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        ctx: &PipelineContext<'_, D, P>,
    ) -> ReaderResolution
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static;
}

/// Enum-dispatched reader resolver.
///
/// Enum dispatch (rather than `Box<dyn ReaderResolver>`) matches the house pattern used
/// by `HostSelector` and `ConnectionPlugin`. Dispatch is via inherent methods; the trait
/// is only an internal contract the variants satisfy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReaderResolverSeam {
    Topology(TopologyReaderResolver),
}

impl ReaderResolverSeam {
    /// A human-readable name for logs and tests.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Topology(s) => s.name(),
        }
    }

    /// Whether a fresh reader is picked on every read (query-level load balancing).
    pub fn is_per_query(&self) -> bool {
        match self {
            Self::Topology(s) => s.is_per_query(),
        }
    }

    /// Resolve the reader host to route a read to.
    ///
    /// Returns the host only; the engine opens a connection to it. The generic lives on
    /// the enum (not the trait) so the trait stays a simple non-generic contract.
    ///
    /// Selection routes through `PluginService::get_host_spec_by_strategy`, so any plugin
    /// in the chain that provides the configured strategy participates (matching JDBC's
    /// `StickyReaderPolicy.pickReader`).
    pub fn resolve_reader_host<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        ctx: &PipelineContext<'_, D, P>,
    ) -> ReaderResolution
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        match self {
            Self::Topology(s) => s.resolve_reader_host(plugins, ctx),
        }
    }
}

/// Topology-based reader resolver used by the `auto` variant.
///
/// Holds the host-selection strategy name read from `readerHostSelectorStrategy`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopologyReaderResolver {
    reader_strategy: String,
}

impl TopologyReaderResolver {
    pub fn new(reader_strategy: impl Into<String>) -> Self {
        Self {
            reader_strategy: reader_strategy.into(),
        }
    }

    /// The host-selection strategy used to pick a reader.
    pub fn reader_strategy(&self) -> &str {
        &self.reader_strategy
    }
}

impl ReaderResolver for TopologyReaderResolver {
    fn name(&self) -> &'static str {
        "TopologyReaderResolver"
    }

    /// Select a reader using the configured strategy via the plugin-service strategy
    /// dispatch, falling back to the writer when no reader is available (single-host
    /// cluster or a topology with no readers), matching the JDBC behavior.
    fn resolve_reader_host<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        ctx: &PipelineContext<'_, D, P>,
    ) -> ReaderResolution
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        // `get_host_spec_by_strategy` filters by role (Reader) and availability. An error
        // (unknown strategy, or no eligible reader) lands in the writer-fallback below.
        let selected = ctx
            .plugin_service
            .get_host_spec_by_strategy(plugins, Some(&HostRole::Reader), &self.reader_strategy, ctx)
            .ok();

        if let Some(reader) = selected {
            return ReaderResolution::Reader(reader);
        }

        // No reader available: fall back to the writer, as the legacy read/write
        // splitting behavior does.
        match ctx.plugin_service.writer() {
            Some(writer) => ReaderResolution::WriterFallback(writer),
            None => ReaderResolution::None,
        }
    }
}
