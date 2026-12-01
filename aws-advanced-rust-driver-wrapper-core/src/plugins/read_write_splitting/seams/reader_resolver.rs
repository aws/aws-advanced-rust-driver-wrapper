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

//! Reader resolver seam — selects (and later opens) a reader connection.
//!
//! The `auto` variant uses [`TopologyReaderResolver`], which selects a reader from the
//! topology using the configured `readerHostSelectorStrategy`. The future `simple`
//! variant connects to a configured read endpoint instead.

/// Internal contract every reader-resolver variant implements. Not part of the public
/// API: the enum [`ReaderResolverSeam`] is the dispatch surface (mirrors the private
/// `Strategy` trait behind `HostSelector`).
pub(crate) trait ReaderResolver {
    /// A human-readable name for logs and tests.
    fn name(&self) -> &'static str;

    // TODO(Stage 4): add the JDBC `switch_to_reader` member — an async, fallible
    // method taking the call-time context that selects a reader via
    // `PluginService::get_host_spec_by_strategy`, opens a connection to it, and
    // switches the current connection (with single-host-cluster -> writer fallback).
    // TODO(Stage 6): add `close_stale_reader_if_necessary` for the sticky-cache
    // lifecycle (close the cached reader when its host leaves the allowed host list).

    /// Whether a fresh reader is picked on every read (query-level load balancing)
    /// rather than reusing one sticky reader.
    // TODO(deferred): query-level load balancing is not implemented; this stays
    // `false` (sticky reader) until that feature lands.
    fn is_per_query(&self) -> bool {
        false
    }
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
}

/// Topology-based reader resolver used by the `auto` variant.
///
/// Holds the host-selection strategy name read from `readerHostSelectorStrategy`, which
/// the Stage 4 `switch_to_reader` implementation will pass to the host selector.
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
}
