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

/// Locates the writer the engine should route writes to.
pub trait WriterResolver: Send + Sync {
    /// A human-readable name for logs and tests.
    fn name(&self) -> &'static str;
}

/// Topology-based writer resolver used by the `auto` variant. Stage 4 implements
/// selecting the writer from `PluginService::writer()` and opening a connection to it.
#[derive(Debug, Default)]
pub struct TopologyWriterResolver;

impl WriterResolver for TopologyWriterResolver {
    fn name(&self) -> &'static str {
        "TopologyWriterResolver"
    }
}
