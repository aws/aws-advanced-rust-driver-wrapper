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

/// Selects the reader the engine should route reads to.
pub trait ReaderResolver: Send + Sync {
    /// A human-readable name for logs and tests.
    fn name(&self) -> &'static str;

    /// Whether a fresh reader is picked on every read (query-level load balancing)
    /// rather than reusing one sticky reader. Always `false` for now; query-level load
    /// balancing is deferred.
    fn is_per_query(&self) -> bool {
        false
    }
}

/// Topology-based reader resolver used by the `auto` variant.
///
/// Holds the host-selection strategy name read from `readerHostSelectorStrategy`.
/// Stage 4 implements reader selection via `PluginService::get_host_spec_by_strategy`
/// and opening a connection to the chosen reader (with writer fallback).
#[derive(Debug)]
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
