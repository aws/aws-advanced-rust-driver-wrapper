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

//! Role classifier seam — decides whether a host is the writer or a reader.
//!
//! The `auto` variant uses [`TopologyRoleClassifier`], which reads the role from the
//! host's topology role. The future `simple` variant classifies by matching the host
//! against configured write/read endpoints instead.

use crate::host_info::{HostRole, HostSpec};

/// Classifies a host as writer or reader.
pub trait RoleClassifier: Send + Sync {
    /// Whether the host plays the writer role.
    fn is_writer(&self, host: &HostSpec) -> bool;

    /// Whether the host plays a reader role.
    fn is_reader(&self, host: &HostSpec) -> bool;
}

/// Topology-based classifier: trusts the role recorded on the `HostSpec`
/// (populated from the cluster topology).
#[derive(Debug, Default)]
pub struct TopologyRoleClassifier;

impl RoleClassifier for TopologyRoleClassifier {
    fn is_writer(&self, host: &HostSpec) -> bool {
        host.role == HostRole::Writer
    }

    fn is_reader(&self, host: &HostSpec) -> bool {
        host.role == HostRole::Reader
    }
}
