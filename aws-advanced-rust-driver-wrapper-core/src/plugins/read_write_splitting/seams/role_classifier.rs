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

/// Internal contract every role classifier variant implements. Not part of the public
/// API: the enum [`RoleClassifierSeam`] is the dispatch surface (mirrors the private
/// `Strategy` trait behind `HostSelector`).
pub(crate) trait RoleClassifier {
    /// Whether the host plays the writer role.
    fn is_writer(&self, host: &HostSpec) -> bool;

    /// Whether the host plays a reader role.
    fn is_reader(&self, host: &HostSpec) -> bool;
}

/// Enum-dispatched role classifier.
///
/// Enum dispatch (rather than `Box<dyn RoleClassifier>`) matches the house pattern
/// used by `HostSelector` and `ConnectionPlugin`, keeps the type `Debug`/`PartialEq`/`Eq`,
/// and avoids heap allocation and virtual calls. Dispatch is via inherent methods; the
/// trait is only an internal contract the variants satisfy. New variants (e.g. an
/// endpoint-based classifier for the Simple variant) are added here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoleClassifierSeam {
    Topology(TopologyRoleClassifier),
}

impl RoleClassifierSeam {
    /// Whether the host plays the writer role.
    pub fn is_writer(&self, host: &HostSpec) -> bool {
        match self {
            Self::Topology(s) => s.is_writer(host),
        }
    }

    /// Whether the host plays a reader role.
    pub fn is_reader(&self, host: &HostSpec) -> bool {
        match self {
            Self::Topology(s) => s.is_reader(host),
        }
    }
}

/// Topology-based classifier: trusts the role recorded on the `HostSpec`
/// (populated from the cluster topology).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TopologyRoleClassifier;

impl RoleClassifier for TopologyRoleClassifier {
    fn is_writer(&self, host: &HostSpec) -> bool {
        host.role == HostRole::Writer
    }

    fn is_reader(&self, host: &HostSpec) -> bool {
        host.role == HostRole::Reader
    }
}
