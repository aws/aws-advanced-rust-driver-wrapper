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

//! Writer resolver seam — locates (and later opens) the writer connection.
//!
//! The `auto` variant uses [`TopologyWriterResolver`], which takes the writer from the
//! topology. The future `simple` variant connects to a configured write endpoint, and
//! the GDB variant adds Global Write Forwarding (where the current connection stays).

/// Internal contract every writer-resolver variant implements. Not part of the public
/// API: the enum [`WriterResolverSeam`] is the dispatch surface (mirrors the private
/// `Strategy` trait behind `HostSelector`).
pub(crate) trait WriterResolver {
    /// A human-readable name for logs and tests.
    fn name(&self) -> &'static str;

    // TODO(Stage 4): add the JDBC `resolve_writer` member — an async, fallible method
    // taking the call-time context that returns a `WriterResolution` (either a newly
    // opened writer connection + host, or STAY to remain on the current connection for
    // Global Write Forwarding). The STAY variant only matters once GDB is implemented.
}

/// Enum-dispatched writer resolver.
///
/// Enum dispatch (rather than `Box<dyn WriterResolver>`) matches the house pattern used
/// by `HostSelector` and `ConnectionPlugin`. Dispatch is via inherent methods; the trait
/// is only an internal contract the variants satisfy.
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
}

/// Topology-based writer resolver used by the `auto` variant.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TopologyWriterResolver;

impl WriterResolver for TopologyWriterResolver {
    fn name(&self) -> &'static str {
        "TopologyWriterResolver"
    }
}
