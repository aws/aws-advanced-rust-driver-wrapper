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

/// Decides which cached slot a connection change updates.
pub trait ConnectionUpdatePolicy: Send + Sync {
    /// The slot to update for a connection now attached to `host`.
    ///
    /// Stage 1 is a stub returning [`UpdateTarget::None`]; Stage 6 wires the
    /// role-based decision.
    fn update_target(&self, host: &HostSpec) -> UpdateTarget;
}

/// Updates the slot that matches the host's role (topology-based classification).
#[derive(Debug, Default)]
pub struct RoleBasedUpdatePolicy;

impl ConnectionUpdatePolicy for RoleBasedUpdatePolicy {
    fn update_target(&self, _host: &HostSpec) -> UpdateTarget {
        // Stage 6 implements role-based slot selection.
        UpdateTarget::None
    }
}
