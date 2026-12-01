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

//! Initial connection handler seam — verifies the role of the initial connection.
//!
//! Per the design decision, the read/write splitting plugin verifies the initial
//! connection's role itself rather than relying on the initial-connection plugin. The
//! `auto` variant uses [`VerifyRoleOnConnect`], configured from
//! `verifyInitialConnectionRole`. Stage 7 implements the `get_host_role` probe and the
//! handling of a role mismatch.

/// Internal contract every initial-connection-handler variant implements. Not part of
/// the public API: the enum [`InitialConnectionHandlerSeam`] is the dispatch surface
/// (mirrors the private `Strategy` trait behind `HostSelector`).
///
/// Handles the initial connection: optionally verifies its role against the database.
pub(crate) trait InitialConnectionHandler {
    // TODO(Stage 7): add the JDBC `on_connect` member — the `open`-pipeline hook. An
    // async, fallible method taking the host, props, the `is_initial_connection` flag,
    // and the downstream `OpenFunc`; it opens the connection, verifies the role via
    // `PluginService::get_host_role` when `verifies_role()` is set, and handles a role
    // mismatch. Maps onto the plugin's `open` override. This handler owns verification
    // rather than relying on the initial-connection plugin.

    /// Whether role verification is enabled.
    fn verifies_role(&self) -> bool;

    /// The reader-selection strategy carried for use during initial-connection
    /// handling (so a verified reader can be chosen consistently with later routing).
    fn reader_strategy(&self) -> &str;
}

/// Enum-dispatched initial-connection handler.
///
/// Enum dispatch (rather than `Box<dyn InitialConnectionHandler>`) matches the house
/// pattern used by `HostSelector` and `ConnectionPlugin`. Dispatch is via inherent
/// methods; the trait is only an internal contract the variants satisfy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InitialConnectionHandlerSeam {
    VerifyRole(VerifyRoleOnConnect),
}

impl InitialConnectionHandlerSeam {
    /// Whether role verification is enabled.
    pub fn verifies_role(&self) -> bool {
        match self {
            Self::VerifyRole(s) => s.verifies_role(),
        }
    }

    /// The reader-selection strategy carried for initial-connection handling.
    pub fn reader_strategy(&self) -> &str {
        match self {
            Self::VerifyRole(s) => s.reader_strategy(),
        }
    }
}

/// Verifies the initial connection's role by querying the database. Owns its own
/// verification independent of the initial-connection plugin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyRoleOnConnect {
    reader_strategy: String,
    verify_role: bool,
}

impl VerifyRoleOnConnect {
    pub fn new(reader_strategy: impl Into<String>, verify_role: bool) -> Self {
        Self {
            reader_strategy: reader_strategy.into(),
            verify_role,
        }
    }
}

impl InitialConnectionHandler for VerifyRoleOnConnect {
    fn verifies_role(&self) -> bool {
        self.verify_role
    }

    fn reader_strategy(&self) -> &str {
        &self.reader_strategy
    }
}
