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
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostRole, HostSpec};
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::ConnectionPlugin;

/// The outcome of successfully resolving a reader host.
///
/// Failure (no reader in a multi-host cluster, an unusable host-selection strategy, or no
/// writer to fall back to on a single-host cluster) is reported as a `PluginError` from
/// [`resolve_reader_host`](ReaderResolverSeam::resolve_reader_host), not a variant here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReaderResolution {
    /// A reader host was selected (multi-host cluster).
    Reader(HostSpec),
    /// A single-host cluster has no reader, so the writer host is used instead.
    WriterFallback(HostSpec),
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

    /// Resolve the reader host to route a read to, skipping the reader hosts in `tried`.
    /// See [`ReaderResolverSeam::resolve_reader_host`] for the semantics.
    fn resolve_reader_host<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        ctx: &PipelineContext<'_, D, P>,
        tried: &[HostSpec],
    ) -> Result<ReaderResolution, PluginError>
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
    /// Mirrors JDBC's `TopologyReaderResolver`:
    /// - a **multi-host** cluster selects a reader via the configured strategy over the
    ///   allowed host list; an unusable strategy or no eligible reader is a
    ///   `PluginError` (JDBC `noReadersAvailable`);
    /// - a **single-host** cluster has no reader, so it falls back to the writer; no
    ///   writer is a `PluginError`.
    ///
    /// `tried` lists reader hosts the caller already failed to open. They are removed from
    /// the candidate set before the strategy runs, so a retry never re-selects a host
    /// that just failed (an unavailable-host filter cannot be relied on: a failed open
    /// does not mark the host unavailable). Once every reader has been tried the
    /// candidate set is empty and resolution returns an error, which is how the caller
    /// learns the readers are exhausted.
    pub fn resolve_reader_host<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        ctx: &PipelineContext<'_, D, P>,
        tried: &[HostSpec],
    ) -> Result<ReaderResolution, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        match self {
            Self::Topology(s) => s.resolve_reader_host(plugins, ctx, tried),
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

    /// Resolve a reader from the allowed host list, mirroring JDBC's
    /// `TopologyReaderResolver`:
    ///
    /// - **Multi-host cluster** (`hosts.len() > 1`): select a reader over that host list
    ///   via the configured strategy (`get_host_spec_by_strategy_from_hosts` with
    ///   `role = Reader`). Any error — an unusable strategy, or no eligible reader — is
    ///   propagated (JDBC `noReadersAvailable`).
    /// - **Single-host cluster** (`hosts.len() <= 1`): there is no reader, so fall back to
    ///   the writer. No writer is a `PluginError`.
    fn resolve_reader_host<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        ctx: &PipelineContext<'_, D, P>,
        tried: &[HostSpec],
    ) -> Result<ReaderResolution, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let hosts = ctx.plugin_service.hosts(&ctx.core_services);

        // Cluster size, not candidate count, decides single- vs multi-host: a retry that
        // has tried every reader must error, not fall back to the writer from here (the
        // caller owns that fallback).
        if hosts.len() > 1 {
            // Multi-host: select a reader over the allowed host list, minus readers that
            // already failed to open. The strategy dispatch filters by role (Reader) and
            // availability and returns an error when the strategy is unusable or no
            // eligible reader exists — propagate it.
            let candidates: Vec<HostSpec> =
                hosts.into_iter().filter(|h| !tried.contains(h)).collect();
            let reader = ctx.plugin_service.get_host_spec_by_strategy_from_hosts(
                plugins,
                &candidates,
                Some(&HostRole::Reader),
                &self.reader_strategy,
                ctx,
            )?;
            return Ok(ReaderResolution::Reader(reader));
        }

        // Single-host cluster: no reader exists, so fall back to the writer.
        match ctx.plugin_service.writer() {
            Some(writer) => Ok(ReaderResolution::WriterFallback(writer)),
            None => Err(PluginError::configuration(
                "No reader or writer host is available to route a read to.",
            )),
        }
    }
}
