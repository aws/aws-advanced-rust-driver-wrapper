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

//! Connection update policy seam — which cached slot a connection switch updates.
//!
//! When the current connection changes (for example after failover), the engine must
//! decide whether the new connection should be recorded as the sticky writer or the
//! sticky reader. The `auto` variant uses [`RoleBasedUpdatePolicy`], which decides from
//! the host's role via the [`RoleClassifier`](super::role_classifier::RoleClassifier).

use crate::host_info::HostSpec;

/// Which cached slot, if any, a changed connection should update.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateTarget {
    /// Record the connection as the cached writer.
    Writer,
    /// Record the connection as the cached reader.
    Reader,
    /// Leave the cached slots unchanged.
    None,
}

/// Internal contract every connection-update-policy variant implements. Not part of the
/// public API: the enum [`ConnectionUpdatePolicySeam`] is the dispatch surface (mirrors
/// the private `Strategy` trait behind `HostSelector`).
///
/// Decides which cached slot a connection change updates.
pub(crate) trait ConnectionUpdatePolicy {
    /// The slot to update for a connection now attached to `host`.
    ///
    // NOTE: this intentionally diverges from the JDBC `ConnectionUpdatePolicy`, which
    // exposes two booleans (`shouldUpdateWriter`/`shouldUpdateReader`) against the live
    // `Connection`. A connection cannot be both writer and reader, so a single
    // enum-returning method keyed on the host's role is used instead.
    // TODO(Stage 6): decide the slot from the host's role (via `RoleClassifier`) and
    // wire this into the engine's `notify_connection_changed` handling. If strict JDBC
    // parity is preferred, split back into two boolean methods here.
    fn update_target(&self, host: &HostSpec) -> UpdateTarget;
}

/// Enum-dispatched connection-update policy.
///
/// Enum dispatch (rather than `Box<dyn ConnectionUpdatePolicy>`) matches the house
/// pattern used by `HostSelector` and `ConnectionPlugin`. Dispatch is via inherent
/// methods; the trait is only an internal contract the variants satisfy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionUpdatePolicySeam {
    RoleBased(RoleBasedUpdatePolicy),
}

impl ConnectionUpdatePolicySeam {
    /// The cached slot, if any, a changed connection on `host` should update.
    pub fn update_target(&self, host: &HostSpec) -> UpdateTarget {
        match self {
            Self::RoleBased(s) => s.update_target(host),
        }
    }
}

/// Updates the slot that matches the host's role (topology-based classification).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RoleBasedUpdatePolicy;

impl ConnectionUpdatePolicy for RoleBasedUpdatePolicy {
    fn update_target(&self, _host: &HostSpec) -> UpdateTarget {
        // TODO(Stage 6): return Writer/Reader based on the host's role; returns `None`
        // (leave cached slots unchanged) until then.
        UpdateTarget::None
    }
}
