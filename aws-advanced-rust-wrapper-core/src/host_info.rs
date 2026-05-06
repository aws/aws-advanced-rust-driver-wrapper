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

//! Host information for cluster topology.

use chrono::{DateTime, Utc};
use std::fmt;

/// Role of a host in the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostRole {
    Writer,
    Reader,
}

/// Specification for a cluster host (instance).
#[derive(Debug, Clone, PartialEq)]
pub struct HostSpec {
    pub host_id: String,
    pub host: String,
    pub port: u16,
    pub role: HostRole,
    pub weight: i64,
    pub last_update_time: DateTime<Utc>,
}

impl HostSpec {
    pub fn new(host_id: String, host: String, port: u16, role: HostRole, weight: i64) -> Self {
        Self {
            host_id,
            host,
            port,
            role,
            weight,
            last_update_time: Utc::now(),
        }
    }
}

impl fmt::Display for HostSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{} ({:?})", self.host, self.port, self.role)
    }
}
