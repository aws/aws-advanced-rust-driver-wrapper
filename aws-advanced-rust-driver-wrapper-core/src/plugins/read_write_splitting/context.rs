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

//! `RwSplitContext` — the mutable engine state the seams read and update.
//!
//! The engine owns one of these and hands it to the seams so they can inspect the
//! current routing state (which host is the sticky writer/reader, whether a split
//! is in progress) and record the hosts they switched to. Keeping this state
//! behind a single struct is what lets the seams stay small and independently testable.
//!
//! ## Why host specs here, not connection wrappers
//!
//! This context tracks the sticky *host specs* and the split flag — the routing state.
//! The live *connection* wrappers (`D::Wrapper`, generic over the driver dialect) are not
//! stored here: this context is non-generic, like the engine and plugin that own it (they
//! live in the enum-dispatched plugin chain and cannot carry a `D` type parameter).
//!
//! Parked connections for reuse across read↔write flips live in the engine's
//! [`ConnectionCache`](super::connection_cache::ConnectionCache), which type-erases the
//! wrapper (`Box<dyn Any + Send>`) to escape that non-generic constraint. The host specs
//! tracked here and the hosts recorded on each cached connection are kept consistent by
//! the engine's switch path.

use crate::host_info::HostSpec;

/// Shared read/write-splitting state, owned by the engine and mutated by the seams.
#[derive(Debug, Default)]
pub struct RwSplitContext {
    /// True while the plugin is actively splitting (has switched away from, or is
    /// managing, the originally-connected host).
    in_read_write_split: bool,

    /// The host the sticky writer connection is attached to, once one is established.
    writer_host: Option<HostSpec>,

    /// The host the sticky reader connection is attached to, once one is established.
    reader_host: Option<HostSpec>,
}

impl RwSplitContext {
    /// Create an empty context: not splitting, no sticky hosts.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether a read/write split is currently in progress.
    pub fn is_in_read_write_split(&self) -> bool {
        self.in_read_write_split
    }

    /// Mark that a read/write split is in progress. Set when the engine first switches
    /// a connection; cleared when the connection returns to its original state.
    pub fn set_in_read_write_split(&mut self, value: bool) {
        self.in_read_write_split = value;
    }

    /// The host the sticky writer connection is attached to, if any.
    pub fn writer_host(&self) -> Option<&HostSpec> {
        self.writer_host.as_ref()
    }

    /// The host the sticky reader connection is attached to, if any.
    pub fn reader_host(&self) -> Option<&HostSpec> {
        self.reader_host.as_ref()
    }

    /// Record the host the writer connection is attached to.
    pub fn set_writer_host(&mut self, host: Option<HostSpec>) {
        self.writer_host = host;
    }

    /// Record the host the reader connection is attached to.
    pub fn set_reader_host(&mut self, host: Option<HostSpec>) {
        self.reader_host = host;
    }
}
